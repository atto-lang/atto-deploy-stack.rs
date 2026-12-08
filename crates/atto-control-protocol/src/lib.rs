//! Stable wire types shared by Atto runtimes and the deploy control plane.
//!
//! Wire compatibility is explicit: clients send `api_version`, and runtimes
//! reject unsupported versions rather than silently misinterpreting commands.

pub mod reconciliation;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const API_VERSION: u16 = 2;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(transparent)]
pub struct ProcessId(pub Uuid);

/// Random UUID generated once per process start and never reused across restarts.
pub type ProcessGeneration = Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct ActorRef {
    pub id: Uuid,
    /// Increments whenever an actor ID is reused or a fresh incarnation starts.
    pub generation: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ActorLifecycle {
    Starting,
    Running,
    Suspended,
    Stopping,
    Stopped,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryUsage {
    /// Bytes currently retained by allocations directly owned by this actor.
    pub retained_bytes: u64,
    /// Cumulative bytes allocated over the actor generation's lifetime.
    pub allocated_total_bytes: u64,
    /// Cumulative bytes released over the actor generation's lifetime.
    pub freed_total_bytes: u64,
    pub mailbox_bytes: u64,
    pub stack_bytes: u64,
    pub native_bytes: u64,
    /// Shared allocations retained by this actor, reported separately and
    /// never added to directly-owned retained bytes.
    pub shared_retained_bytes: u64,
    /// Runtime accounting that cannot currently be attributed to an actor.
    pub unattributed_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MailboxStats {
    pub queued_messages: u64,
    pub queued_bytes: u64,
    pub messages_received_total: u64,
    pub messages_processed_total: u64,
    pub oldest_message_age_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ActorSnapshot {
    pub actor: ActorRef,
    pub group: String,
    pub actor_type: String,
    pub lifecycle: ActorLifecycle,
    pub memory: MemoryUsage,
    pub mailbox: MailboxStats,
    pub cpu_time_ns: u64,
    pub last_state_change_unix_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ActorGroupSnapshot {
    pub name: String,
    pub desired_replicas: u32,
    pub ready_replicas: u32,
    pub starting_replicas: u32,
    pub failed_replicas: u32,
    pub generation: u64,
    pub state_model: GroupStateModel,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GroupStateModel {
    Stateless,
    Partitioned,
    Singleton,
    StatefulUnmanaged,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ProcessMemory {
    pub rss_bytes: u64,
    pub heap_used_bytes: u64,
    pub heap_reserved_bytes: u64,
    pub allocated_total_bytes: u64,
    pub freed_total_bytes: u64,
    pub native_bytes: u64,
    pub stack_bytes: u64,
    pub mailbox_bytes: u64,
    pub unattributed_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ProcessCpu {
    pub user_time_ns: u64,
    pub system_time_ns: u64,
    pub utilization_percent: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ProcessSnapshot {
    pub api_version: u16,
    pub process_id: ProcessId,
    /// New random value on every process start; invalidates stale control requests.
    pub process_generation: ProcessGeneration,
    pub runtime_version: String,
    pub sampled_at_unix_ms: u64,
    pub uptime_ms: u64,
    pub actor_count: u64,
    pub running_actor_count: u64,
    pub suspended_actor_count: u64,
    pub memory: ProcessMemory,
    pub cpu: ProcessCpu,
    pub groups: Vec<ActorGroupSnapshot>,
    /// False means counters may have been sampled across concurrent updates.
    pub accounting_consistent: bool,
}

/// Bounded page of actors. The cursor is opaque to clients and bound to the
/// process snapshot generation by the runtime implementation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ActorPage {
    pub api_version: u16,
    /// Process identity prevents a misrouted adapter response from being attributed to another process.
    pub process_id: ProcessId,
    pub process_generation: ProcessGeneration,
    pub sampled_at_unix_ms: u64,
    pub actors: Vec<ActorSnapshot>,
    pub next_cursor: Option<String>,
    pub total_estimate: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScaleGroupRequest {
    pub api_version: u16,
    pub desired_replicas: u32,
    /// Optimistic concurrency guard against scaling from a stale console view.
    pub expected_generation: u64,
    /// Must match the current runtime process boot generation.
    pub expected_process_generation: ProcessGeneration,
    /// Runtime durably records the operation receipt before side effects.
    /// Same-key/same-command retries return that original receipt; same-key
    /// requests with a different command are rejected without side effects.
    pub idempotency_key: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeployRequest {
    pub api_version: u16,
    pub application: String,
    pub version: String,
    pub actor_type: String,
    pub group: String,
    pub replicas: u32,
    pub state_model: GroupStateModel,
    pub memory_limit_bytes_per_actor: Option<u64>,
    /// Must match the current runtime process boot generation.
    pub expected_process_generation: ProcessGeneration,
    /// Runtime durably records the operation receipt before side effects.
    /// Same-key/same-command retries return that original receipt; same-key
    /// requests with a different command are rejected without side effects.
    pub idempotency_key: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RestartActorRequest {
    pub api_version: u16,
    pub actor: ActorRef,
    pub reason: String,
    /// Must match the current runtime process boot generation.
    pub expected_process_generation: ProcessGeneration,
    /// Runtime durably records the operation receipt before side effects.
    /// Same-key/same-command retries return that original receipt; same-key
    /// requests with a different command are rejected without side effects.
    pub idempotency_key: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
/// Durable runtime-side operation receipt. The runtime must persist this
/// receipt before acknowledging admission and return the same identity and
/// acceptance time for every retry of the original idempotency key.
pub struct OperationAccepted {
    pub api_version: u16,
    pub operation_id: Uuid,
    pub accepted_at_unix_ms: u64,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RuntimeError {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ProtocolError {
    #[error("unsupported API version {0}")]
    UnsupportedVersion(u16),
    #[error("invalid resource name")]
    InvalidResourceName,
    #[error("replica count must be between 1 and 100000")]
    InvalidReplicaCount,
    #[error("idempotency key must not be the nil UUID")]
    InvalidIdempotencyKey,
    #[error("memory limit must be greater than zero")]
    InvalidMemoryLimit,
    #[error("process generation must not be the nil UUID")]
    InvalidProcessGeneration,
    #[error("scale generation must be nonzero and have room to advance")]
    InvalidScaleGeneration,
}

pub fn validate_api_version(version: u16) -> Result<(), ProtocolError> {
    if version == API_VERSION {
        Ok(())
    } else {
        Err(ProtocolError::UnsupportedVersion(version))
    }
}

/// Keep path segments unambiguous and safe for runtime endpoint routing.
pub fn validate_resource_name(value: &str) -> Result<(), ProtocolError> {
    if value.is_empty()
        || value == "."
        || value == ".."
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(ProtocolError::InvalidResourceName);
    }
    Ok(())
}

pub fn validate_replica_count(replicas: u32) -> Result<(), ProtocolError> {
    if (1..=100_000).contains(&replicas) {
        Ok(())
    } else {
        Err(ProtocolError::InvalidReplicaCount)
    }
}

pub fn validate_idempotency_key(key: Uuid) -> Result<(), ProtocolError> {
    if key.is_nil() {
        Err(ProtocolError::InvalidIdempotencyKey)
    } else {
        Ok(())
    }
}

pub fn validate_memory_limit(limit: Option<u64>) -> Result<(), ProtocolError> {
    if limit == Some(0) {
        Err(ProtocolError::InvalidMemoryLimit)
    } else {
        Ok(())
    }
}

pub fn validate_process_generation(generation: ProcessGeneration) -> Result<(), ProtocolError> {
    if generation.is_nil() {
        Err(ProtocolError::InvalidProcessGeneration)
    } else {
        Ok(())
    }
}

/// Scaling must be able to advance the observed group generation without wrapping.
pub fn validate_scale_generation(generation: u64) -> Result<(), ProtocolError> {
    if generation == 0 || generation == u64::MAX {
        Err(ProtocolError::InvalidScaleGeneration)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scale_generation_has_room_to_advance() {
        assert!(validate_scale_generation(0).is_err());
        assert!(validate_scale_generation(1).is_ok());
        assert!(validate_scale_generation(u64::MAX - 1).is_ok());
        assert!(validate_scale_generation(u64::MAX).is_err());
    }

    #[test]
    fn scale_request_round_trips_with_idempotency_and_generation() {
        let value = ScaleGroupRequest {
            api_version: API_VERSION,
            desired_replicas: 12,
            expected_generation: 7,
            expected_process_generation: Uuid::new_v4(),
            idempotency_key: Uuid::new_v4(),
        };
        let encoded = serde_json::to_string(&value).unwrap();
        let decoded: ScaleGroupRequest = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, value);
    }

    #[test]
    fn old_generation_is_part_of_actor_identity() {
        let id = Uuid::new_v4();
        let old = ActorRef { id, generation: 1 };
        let new = ActorRef { id, generation: 2 };
        assert_ne!(old, new, "actor ID reuse must not inherit old accounting");
    }

    #[test]
    fn resource_names_cannot_inject_path_segments() {
        assert!(validate_resource_name("http-workers.v2").is_ok());
        assert!(validate_resource_name("../admin").is_err());
        assert!(validate_resource_name(".").is_err());
        assert!(validate_resource_name("..").is_err());
        assert!(validate_resource_name("group/name").is_err());
        assert!(validate_resource_name("").is_err());
    }

    #[test]
    fn replica_bounds_are_enforced() {
        assert!(validate_replica_count(1).is_ok());
        assert!(validate_replica_count(100_000).is_ok());
        assert!(validate_replica_count(0).is_err());
        assert!(validate_replica_count(100_001).is_err());
    }

    #[test]
    fn rejects_nil_idempotency_keys() {
        assert!(validate_idempotency_key(Uuid::nil()).is_err());
        assert!(validate_idempotency_key(Uuid::new_v4()).is_ok());
    }

    #[test]
    fn rejects_zero_memory_limits() {
        assert!(validate_memory_limit(Some(0)).is_err());
        assert!(validate_memory_limit(Some(1)).is_ok());
        assert!(validate_memory_limit(None).is_ok());
    }

    #[test]
    fn process_generation_is_required_and_cannot_be_reused_as_nil() {
        assert!(validate_process_generation(Uuid::nil()).is_err());
        assert!(validate_process_generation(Uuid::new_v4()).is_ok());
    }
}

/// Backend-neutral operational sampling helpers. Samples are scoped to a
/// process boot and actor incarnation; callers must provide monotonic runtime
/// ticks, not wall-clock time. These helpers do not collect runtime metrics.
pub mod observability {
    use super::{ActorRef, ProcessGeneration, ProcessId};

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct CounterSample {
        pub process: ProcessId,
        pub boot: ProcessGeneration,
        pub actor: ActorRef,
        pub monotonic_ns: u64,
        pub received: u64,
        pub processed: u64,
        pub cpu_ns: u64,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct CounterDelta {
        pub elapsed_ns: u64,
        pub received: u64,
        pub processed: u64,
        pub cpu_ns: u64,
    }

    /// None means unavailable, not zero. Never bridge a restart, a counter
    /// regression, a saturated counter, or a non-increasing sample clock.
    pub fn counter_delta(old: &CounterSample, new: &CounterSample) -> Option<CounterDelta> {
        if old.process != new.process
            || old.boot != new.boot
            || old.actor != new.actor
            || old.process.0.is_nil()
            || old.boot.is_nil()
            || old.actor.id.is_nil()
            || old.actor.generation == 0
            || old.processed > old.received
            || new.processed > new.received
            || [
                old.received,
                old.processed,
                old.cpu_ns,
                new.received,
                new.processed,
                new.cpu_ns,
            ]
            .contains(&u64::MAX)
        {
            return None;
        }
        let elapsed_ns = new.monotonic_ns.checked_sub(old.monotonic_ns)?;
        if elapsed_ns == 0 {
            return None;
        }
        Some(CounterDelta {
            elapsed_ns,
            received: new.received.checked_sub(old.received)?,
            processed: new.processed.checked_sub(old.processed)?,
            cpu_ns: new.cpu_ns.checked_sub(old.cpu_ns)?,
        })
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Pressure {
        Unknown,
        Normal,
        High,
        Full,
    }

    /// Use exact integer arithmetic, including near u64::MAX. A capacity
    /// of zero or missing capacity is unknown; an over-capacity observation
    /// is inconsistent, not a valid full mailbox. High means at least 80%.
    pub fn mailbox_pressure(depth: u64, capacity: Option<u64>) -> Pressure {
        match capacity {
            Some(cap) if cap > 0 && depth <= cap => {
                if depth == cap {
                    Pressure::Full
                } else if u128::from(depth) * 5 >= u128::from(cap) * 4 {
                    Pressure::High
                } else {
                    Pressure::Normal
                }
            }
            _ => Pressure::Unknown,
        }
    }

    /// Disjoint actor states must fit within the total even when counters
    /// are at integer limits. Saturating addition would hide overflow.
    pub fn valid_state_counts(total: u64, running: u64, suspended: u64) -> bool {
        running <= total && suspended <= total - running
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use uuid::Uuid;

        #[test]
        fn exhaustive_small_state_counts() {
            for total in 0..=31 {
                for running in 0..=31 {
                    for suspended in 0..=31 {
                        assert_eq!(
                            valid_state_counts(total, running, suspended),
                            u128::from(running) + u128::from(suspended) <= u128::from(total)
                        );
                    }
                }
            }
            assert!(!valid_state_counts(u64::MAX, u64::MAX, 1));
            assert!(valid_state_counts(u64::MAX, u64::MAX - 1, 1));
        }

        #[test]
        fn exhaustive_pressure_classification() {
            for cap in 0..=255 {
                for depth in 0..=256 {
                    let expected = if cap == 0 || depth > cap {
                        Pressure::Unknown
                    } else if depth == cap {
                        Pressure::Full
                    } else if depth >= (cap * 4_u64).div_ceil(5) {
                        Pressure::High
                    } else {
                        Pressure::Normal
                    };
                    assert_eq!(mailbox_pressure(depth, Some(cap)), expected);
                }
            }
            assert_eq!(mailbox_pressure(0, None), Pressure::Unknown);
            assert_eq!(mailbox_pressure(u64::MAX, Some(u64::MAX)), Pressure::Full);
            assert_eq!(
                mailbox_pressure(u64::MAX - 1, Some(u64::MAX)),
                Pressure::High
            );
        }

        fn sample() -> CounterSample {
            CounterSample {
                process: ProcessId(Uuid::from_u128(1)),
                boot: Uuid::from_u128(2),
                actor: ActorRef {
                    id: Uuid::from_u128(3),
                    generation: 1,
                },
                monotonic_ns: 10,
                received: 12,
                processed: 9,
                cpu_ns: 3,
            }
        }

        #[test]
        fn counter_deltas_are_generation_scoped_and_fail_closed() {
            let old = sample();
            let mut new = old.clone();
            new.monotonic_ns = 20;
            new.received = 14;
            new.processed = 13;
            new.cpu_ns = 4;
            assert_eq!(
                counter_delta(&old, &new),
                Some(CounterDelta {
                    elapsed_ns: 10,
                    received: 2,
                    processed: 4,
                    cpu_ns: 1,
                })
            );
            let mut invalid = new.clone();
            invalid.boot = Uuid::from_u128(4);
            assert_eq!(counter_delta(&old, &invalid), None);
            invalid = new.clone();
            invalid.actor.generation += 1;
            assert_eq!(counter_delta(&old, &invalid), None);
            invalid = new.clone();
            invalid.process = ProcessId(Uuid::from_u128(5));
            assert_eq!(counter_delta(&old, &invalid), None);
            invalid = new.clone();
            invalid.monotonic_ns = old.monotonic_ns;
            assert_eq!(counter_delta(&old, &invalid), None);
            invalid = new.clone();
            invalid.cpu_ns = 2;
            assert_eq!(counter_delta(&old, &invalid), None);
            invalid = new.clone();
            invalid.received = u64::MAX;
            assert_eq!(counter_delta(&old, &invalid), None);
            invalid = new;
            invalid.processed = 15;
            assert_eq!(counter_delta(&old, &invalid), None);
        }
    }
}

/// Scalar wire building blocks for the canonical actor-memory contract.
/// This is deliberately separate from the existing v2 numeric snapshot.
/// A backend must substantiate a metric before marking it Supported.
pub mod canonical_memory {
    use serde::{Deserialize, Serialize};

    /// A nonnegative signed-i64 byte count. Serialized as a canonical decimal
    /// string so clients cannot round values above JavaScript's safe integer.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(try_from = "String", into = "String")]
    pub struct MetricBytes(u64);

    impl MetricBytes {
        pub const MAX: u64 = i64::MAX as u64;

        pub fn get(self) -> u64 {
            self.0
        }
    }

    impl TryFrom<u64> for MetricBytes {
        type Error = &'static str;

        fn try_from(value: u64) -> Result<Self, Self::Error> {
            if value > Self::MAX {
                return Err("metric exceeds signed i64");
            }
            Ok(Self(value))
        }
    }

    impl TryFrom<String> for MetricBytes {
        type Error = &'static str;

        fn try_from(value: String) -> Result<Self, Self::Error> {
            let bytes = value.as_bytes();
            if bytes.is_empty()
                || bytes.len() > 19
                || (bytes.len() > 1 && bytes[0] == b'0')
                || !bytes.iter().all(u8::is_ascii_digit)
            {
                return Err("metric must be a bounded canonical decimal string");
            }
            let parsed = value.parse::<u64>().map_err(|_| "invalid metric")?;
            Self::try_from(parsed)
        }
    }

    impl From<MetricBytes> for String {
        fn from(value: MetricBytes) -> Self {
            value.0.to_string()
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
    pub enum MemoryMetric {
        Unsupported {},
        Supported { value: MetricBytes },
    }

    impl MemoryMetric {
        /// None is genuinely unsupported. Out-of-range observations are
        /// errors, not unsupported or fabricated zero values.
        pub fn from_observation(value: Option<u64>) -> Result<Self, &'static str> {
            match value {
                None => Ok(Self::Unsupported {}),
                Some(value) => Ok(Self::Supported {
                    value: MetricBytes::try_from(value)?,
                }),
            }
        }
    }

    /// Exactly the eight aggregate-eligible categories in the canonical
    /// memory observation contract. Combined shard reservations and process
    /// RSS are deliberately excluded from this enum.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    #[repr(u8)]
    pub enum AttributionCategory {
        PrivateHeap = 0,
        PrivateShard = 1,
        SharedShard = 2,
        SharedMailbox = 3,
        Output = 4,
        Native = 5,
        Stack = 6,
        ActorUnattributed = 7,
    }

    /// Compute a total only over explicitly disjoint, supported, distinct
    /// categories. The caller must substantiate disjointness; this helper
    /// cannot establish physical allocation provenance.
    pub fn checked_attributed_total(
        disjoint: bool,
        categories: &[(AttributionCategory, MemoryMetric)],
    ) -> Option<MetricBytes> {
        if !disjoint || categories.is_empty() || categories.len() > 8 {
            return None;
        }
        let mut seen = 0_u8;
        let mut total = 0_u64;
        for &(category, metric) in categories {
            let bit = 1_u8 << category as u8;
            if seen & bit != 0 {
                return None;
            }
            seen |= bit;
            let MemoryMetric::Supported { value } = metric else {
                return None;
            };
            total = total.checked_add(value.get())?;
            if total > MetricBytes::MAX {
                return None;
            }
        }
        MetricBytes::try_from(total).ok()
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn aggregate_requires_disjoint_supported_distinct_categories() {
            use AttributionCategory::*;
            let zero = MemoryMetric::from_observation(Some(0)).unwrap();
            let max = MemoryMetric::from_observation(Some(MetricBytes::MAX)).unwrap();
            let one = MemoryMetric::from_observation(Some(1)).unwrap();
            let missing = MemoryMetric::from_observation(None).unwrap();
            assert_eq!(checked_attributed_total(true, &[]), None);
            assert_eq!(
                checked_attributed_total(false, &[(PrivateHeap, zero)]),
                None
            );
            assert_eq!(
                checked_attributed_total(true, &[(PrivateHeap, zero)]).map(MetricBytes::get),
                Some(0)
            );
            assert_eq!(
                checked_attributed_total(true, &[(PrivateHeap, zero), (PrivateHeap, one)]),
                None
            );
            assert_eq!(
                checked_attributed_total(true, &[(PrivateHeap, max), (SharedMailbox, one)]),
                None
            );
            assert_eq!(checked_attributed_total(true, &[(Native, missing)]), None);
            assert_eq!(
                checked_attributed_total(true, &[(PrivateHeap, max), (SharedMailbox, zero)])
                    .map(MetricBytes::get),
                Some(MetricBytes::MAX)
            );
        }

        #[test]
        fn aggregate_matches_wide_integer_reference() {
            use AttributionCategory::*;
            let categories = [
                PrivateHeap,
                PrivateShard,
                SharedShard,
                SharedMailbox,
                Output,
                Native,
                Stack,
                ActorUnattributed,
            ];
            let values = [
                None,
                Some(0),
                Some(1),
                Some(2),
                Some(MetricBytes::MAX - 1),
                Some(MetricBytes::MAX),
            ];
            let mut cases = 0;
            for a in categories {
                for b in categories {
                    for c in categories {
                        for x in values {
                            for y in values {
                                for z in values {
                                    let items = [
                                        (a, MemoryMetric::from_observation(x).unwrap()),
                                        (b, MemoryMetric::from_observation(y).unwrap()),
                                        (c, MemoryMetric::from_observation(z).unwrap()),
                                    ];
                                    for disjoint in [false, true] {
                                        let expected = match (x, y, z) {
                                            (Some(x), Some(y), Some(z))
                                                if disjoint && a != b && a != c && b != c =>
                                            {
                                                let sum =
                                                    u128::from(x) + u128::from(y) + u128::from(z);
                                                (sum <= u128::from(MetricBytes::MAX))
                                                    .then_some(sum as u64)
                                            }
                                            _ => None,
                                        };
                                        assert_eq!(
                                            checked_attributed_total(disjoint, &items)
                                                .map(MetricBytes::get),
                                            expected
                                        );
                                        cases += 1;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            assert_eq!(cases, 221_184);
        }

        #[test]
        fn canonical_values_round_trip_without_precision_loss() {
            for value in [
                0,
                1,
                (1 << 53) - 1,
                1 << 53,
                (1 << 53) + 1,
                MetricBytes::MAX,
            ] {
                let metric = MemoryMetric::from_observation(Some(value)).unwrap();
                let wire = serde_json::to_string(&metric).unwrap();
                let expected = format!(r#"{{"state":"supported","value":"{value}"}}"#);
                assert_eq!(wire, expected);
                assert_eq!(serde_json::from_str::<MemoryMetric>(&wire).unwrap(), metric);
            }
        }

        #[test]
        fn unsupported_is_not_zero_or_overflow() {
            let missing = MemoryMetric::from_observation(None).unwrap();
            assert_eq!(
                serde_json::to_string(&missing).unwrap(),
                r#"{"state":"unsupported"}"#
            );
            assert_ne!(missing, MemoryMetric::from_observation(Some(0)).unwrap());
            assert!(MemoryMetric::from_observation(Some(MetricBytes::MAX + 1)).is_err());
            assert!(MemoryMetric::from_observation(Some(u64::MAX)).is_err());
        }

        #[test]
        fn malformed_wire_metrics_fail_closed() {
            for wire in [
                r#"{"state":"supported","value":0}"#,
                r#"{"state":"supported","value":"00"}"#,
                r#"{"state":"supported","value":"-1"}"#,
                r#"{"state":"supported","value":"+1"}"#,
                r#"{"state":"supported","value":"1e3"}"#,
                r#"{"state":"supported","value":" 1"}"#,
                r#"{"state":"supported","value":"9223372036854775808"}"#,
                r#"{"state":"supported","value":"18446744073709551615"}"#,
                r#"{"state":"supported"}"#,
                r#"{"state":"unsupported","value":"0"}"#,
                r#"{"state":"unsupported","extra":true}"#,
                r#"{"state":"supported","value":"0","extra":true}"#,
                r#"{"state":"unknown"}"#,
                r#"{"state":"supported","value":"1","value":"2"}"#,
            ] {
                assert!(
                    serde_json::from_str::<MemoryMetric>(wire).is_err(),
                    "{wire}"
                );
            }
            let oversized = format!(
                r#"{{"state":"supported","value":"{}"}}"#,
                "9".repeat(100_000)
            );
            assert!(serde_json::from_str::<MemoryMetric>(&oversized).is_err());
        }
    }
}
