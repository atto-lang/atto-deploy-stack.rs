//! Bounded collector-side telemetry and an opt-in ClickHouse sink.
//! This is not the actor hot path: runtime producers need a separate bounded handoff.

use std::collections::VecDeque;
use std::time::Duration;

pub mod handoff;
pub mod retry;
#[cfg(target_has_atomic = "64")]
pub mod spsc;

use serde::Serialize;
use uuid::Uuid;

pub const MAX_QUEUE: usize = 65_536;
pub const MAX_BATCH: usize = 4_096;
pub const MAX_BODY_BYTES: usize = 2 * 1024 * 1024;
const MAX_TIMESTAMP_MS: u64 = 4_102_444_800_000;
const INSERT: &str = "INSERT INTO atto_telemetry.events_v1 FORMAT JSONEachRow";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    ActorSpawn,
    ActorStop,
    ActorRestart,
    MailboxDepth,
    MailboxBytes,
    CpuTimeNs,
    SuspensionTimeNs,
    RetainedBytes,
    AllocatedBytes,
    BackpressureNs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct Event {
    pub timestamp_ms: u64,
    pub process_id: Uuid,
    pub process_generation: Uuid,
    pub sequence: u64,
    pub actor_id: Option<Uuid>,
    pub actor_generation: Option<u64>,
    pub kind: EventKind,
    pub value: u64,
    /// Inverse inclusion probability; 1 for unsampled events.
    pub sample_weight: u32,
}

impl Event {
    fn valid(&self) -> bool {
        let actor_valid = match (self.actor_id, self.actor_generation) {
            (None, None) => true,
            (Some(id), Some(_)) => !id.is_nil(),
            _ => false,
        };
        actor_valid
            && !self.process_id.is_nil()
            && !self.process_generation.is_nil()
            && self.timestamp_ms < MAX_TIMESTAMP_MS
            && self.sample_weight > 0
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Admission {
    Accepted,
    Invalid,
    Full,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    pub accepted: u64,
    pub invalid: u64,
    pub dropped_full: u64,
    pub acknowledged: u64,
}

pub struct Collector {
    queue: VecDeque<Event>,
    capacity: usize,
    batch_limit: usize,
    pending: usize,
    counters: Counters,
}

impl Collector {
    pub fn new(capacity: usize, batch_limit: usize) -> Option<Self> {
        if capacity == 0
            || capacity > MAX_QUEUE
            || batch_limit == 0
            || batch_limit > MAX_BATCH
            || batch_limit > capacity
        {
            return None;
        }
        Some(Self {
            queue: VecDeque::with_capacity(capacity),
            capacity,
            batch_limit,
            pending: 0,
            counters: Counters::default(),
        })
    }

    pub fn enqueue(&mut self, event: Event) -> Admission {
        if !event.valid() {
            self.counters.invalid = self.counters.invalid.saturating_add(1);
            return Admission::Invalid;
        }
        if self.queue.len() == self.capacity {
            self.counters.dropped_full = self.counters.dropped_full.saturating_add(1);
            return Admission::Full;
        }
        self.queue.push_back(event);
        self.counters.accepted = self.counters.accepted.saturating_add(1);
        Admission::Accepted
    }

    pub fn len(&self) -> usize {
        self.queue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub fn counters(&self) -> Counters {
        self.counters
    }

    fn prepare(&mut self) -> Result<Vec<u8>, ExportError> {
        if self.pending == 0 {
            self.pending = self.queue.len().min(self.batch_limit);
        }
        let mut body = Vec::new();
        for event in self.queue.iter().take(self.pending) {
            serde_json::to_writer(&mut body, event)?;
            body.push(b'\n');
            if body.len() > MAX_BODY_BYTES {
                return Err(ExportError::BodyLimit);
            }
        }
        Ok(body)
    }

    fn acknowledge(&mut self) -> usize {
        let count = self.pending;
        drop(self.queue.drain(..count));
        self.pending = 0;
        self.counters.acknowledged = self.counters.acknowledged.saturating_add(count as u64);
        count
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ExportError {
    #[error("invalid trusted ClickHouse endpoint")]
    Endpoint,
    #[error("telemetry batch exceeds encoded body limit")]
    BodyLimit,
    #[error("telemetry encoding failed")]
    Encoding(#[from] serde_json::Error),
    #[error("ClickHouse transport failed")]
    Transport,
    #[error("ClickHouse rejected insert (HTTP {0})")]
    Status(u16),
    #[error("unexpected nonempty ClickHouse insert response")]
    ResponseBody,
}

/// Explicitly constructed by an operator; endpoint must never come from event data.
/// HTTPS is required except for literal loopback HTTP used in local development.
pub struct ClickHouseSink {
    client: reqwest::Client,
    endpoint: url::Url,
    credentials: Option<(String, String)>,
}

impl ClickHouseSink {
    pub fn new(
        endpoint: url::Url,
        credentials: Option<(String, String)>,
    ) -> Result<Self, ExportError> {
        let loopback = match endpoint.host() {
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
        let allowed_scheme =
            endpoint.scheme() == "https" || endpoint.scheme() == "http" && loopback;
        if !allowed_scheme
            || endpoint.host().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(ExportError::Endpoint);
        }
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|_| ExportError::Transport)?;
        Ok(Self {
            client,
            endpoint,
            credentials,
        })
    }

    /// Single collector owner. Failed or cancelled requests retain the same
    /// prefix for retry. An ambiguous server commit can produce duplicate rows.
    pub async fn flush(&self, collector: &mut Collector) -> Result<usize, ExportError> {
        let body = collector.prepare()?;
        if body.is_empty() {
            return Ok(0);
        }
        let mut request = self
            .client
            .post(self.endpoint.clone())
            .query(&[
                ("query", INSERT),
                ("wait_end_of_query", "1"),
                ("async_insert", "0"),
            ])
            .header("Content-Type", "application/x-ndjson")
            .body(body);
        if let Some((user, password)) = &self.credentials {
            request = request.basic_auth(user, Some(password));
        }
        let mut response = request.send().await.map_err(|_| ExportError::Transport)?;
        if !response.status().is_success() {
            return Err(ExportError::Status(response.status().as_u16()));
        }
        // Do not buffer arbitrary response bodies or log server-provided text.
        if response
            .chunk()
            .await
            .map_err(|_| ExportError::Transport)?
            .is_some()
        {
            return Err(ExportError::ResponseBody);
        }
        Ok(collector.acknowledge())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(sequence: u64) -> Event {
        Event {
            timestamp_ms: 1_800_000_000_000,
            process_id: Uuid::from_u128(1),
            process_generation: Uuid::from_u128(2),
            sequence,
            actor_id: Some(Uuid::from_u128(3)),
            actor_generation: Some(1),
            kind: EventKind::MailboxDepth,
            value: 42,
            sample_weight: 1,
        }
    }

    #[test]
    fn bounds_and_invalid_identity() {
        assert!(Collector::new(0, 1).is_none());
        assert!(Collector::new(MAX_QUEUE + 1, 1).is_none());
        assert!(Collector::new(MAX_QUEUE, MAX_BATCH + 1).is_none());
        assert!(Collector::new(1, 2).is_none());
        assert!(Collector::new(1, 0).is_none());
        let mut queue = Collector::new(1, 1).unwrap();
        let mut invalid = event(0);
        invalid.actor_generation = None;
        assert_eq!(queue.enqueue(invalid), Admission::Invalid);
        invalid = event(0);
        invalid.process_generation = Uuid::nil();
        assert_eq!(queue.enqueue(invalid), Admission::Invalid);
        invalid = event(0);
        invalid.sample_weight = 0;
        assert_eq!(queue.enqueue(invalid), Admission::Invalid);
        assert_eq!(queue.enqueue(event(1)), Admission::Accepted);
        assert_eq!(queue.enqueue(event(2)), Admission::Full);
        assert_eq!(queue.len(), 1);
        assert_eq!(queue.counters().invalid, 3);
        assert_eq!(queue.counters().dropped_full, 1);
    }

    #[test]
    fn retry_prefix_survives_new_admissions() {
        let mut queue = Collector::new(4, 3).unwrap();
        assert_eq!(queue.enqueue(event(1)), Admission::Accepted);
        let original = queue.prepare().unwrap();
        assert_eq!(queue.enqueue(event(2)), Admission::Accepted);
        assert_eq!(queue.prepare().unwrap(), original);
        assert_eq!(queue.acknowledge(), 1);
        assert_eq!(queue.len(), 1);
        let body = queue.prepare().unwrap();
        assert_ne!(body, original);
        let row: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(row["sequence"], 2);
        assert_eq!(queue.acknowledge(), 1);
        assert!(queue.is_empty());
        assert_eq!(queue.counters().acknowledged, 2);
    }

    #[test]
    fn bounded_exhaustive_transition_histories() {
        // 4^7 histories: admit, prepare, acknowledge, invalid admission.
        for history in 0_u32..4_u32.pow(7) {
            let mut queue = Collector::new(3, 2).unwrap();
            let mut model = Vec::new();
            let mut pending = 0;
            let mut prior = None;
            for step in 0..7 {
                match (history >> (2 * step)) & 3 {
                    0 => {
                        let e = event(step as u64);
                        let result = queue.enqueue(e);
                        if model.len() == 3 {
                            assert_eq!(result, Admission::Full);
                        } else {
                            assert_eq!(result, Admission::Accepted);
                            model.push(e);
                        }
                    }
                    1 => {
                        if pending == 0 {
                            pending = model.len().min(2);
                        }
                        let bytes = queue.prepare().unwrap();
                        let mut expected = Vec::new();
                        for e in model.iter().take(pending) {
                            serde_json::to_writer(&mut expected, e).unwrap();
                            expected.push(b'\n');
                        }
                        assert_eq!(bytes, expected);
                        if let Some(old) = &prior {
                            assert_eq!(&bytes, old);
                        }
                        if pending != 0 {
                            prior = Some(bytes);
                        }
                    }
                    2 => {
                        assert_eq!(queue.acknowledge(), pending);
                        drop(model.drain(..pending));
                        pending = 0;
                        prior = None;
                    }
                    _ => {
                        let mut e = event(step as u64);
                        e.sample_weight = 0;
                        assert_eq!(queue.enqueue(e), Admission::Invalid);
                    }
                }
                assert_eq!(queue.len(), model.len());
                assert!(queue.len() <= 3);
                assert_eq!(queue.pending, pending);
                assert_eq!(
                    queue.counters().accepted,
                    queue.counters().acknowledged + queue.len() as u64
                );
            }
        }
    }

    #[test]
    fn endpoint_policy() {
        for endpoint in [
            "http://example.com",
            "https://user:secret@example.com",
            "https://example.com?query=SELECT",
            "https://example.com#fragment",
        ] {
            assert!(ClickHouseSink::new(endpoint.parse().unwrap(), None).is_err());
        }
        for endpoint in ["https://example.com", "http://127.0.0.1:8123"] {
            assert!(ClickHouseSink::new(endpoint.parse().unwrap(), None).is_ok());
        }
    }
}
