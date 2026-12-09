//! Collector-side retry gate. No sleeps, tasks or producer dependencies.

use std::time::{Duration, Instant};

use super::{ClickHouseSink, Collector, ExportError};

const BASE: Duration = Duration::from_millis(250);
const CAP: Duration = Duration::from_secs(30);
// The HTTP sink has a ten-second total timeout.
const REQUEST_BUDGET: Duration = Duration::from_secs(10);

#[derive(Debug, PartialEq, Eq)]
pub enum Deferred {
    Empty,
    CoolingDown(Duration),
    OperatorResetRequired,
}

#[derive(Debug)]
pub enum Attempt {
    Deferred(Deferred),
    Delivered(usize),
    Failed(ExportError),
}

#[derive(Default)]
pub struct RetryGate {
    failures: u32,
    not_before: Option<Instant>,
    blocked: bool,
}

fn delay(failures: u32) -> Duration {
    BASE.saturating_mul(1_u32 << failures.saturating_sub(1).min(7))
        .min(CAP)
}

fn retryable(error: &ExportError) -> bool {
    match error {
        ExportError::Transport | ExportError::ResponseBody => true,
        ExportError::Status(code) => matches!(*code, 408 | 429 | 500..=599),
        _ => false,
    }
}

impl RetryGate {
    fn reserve(&mut self, now: Instant) -> Result<(), Deferred> {
        if self.blocked {
            return Err(Deferred::OperatorResetRequired);
        }
        if let Some(deadline) = self.not_before {
            if now < deadline {
                return Err(Deferred::CoolingDown(deadline.duration_since(now)));
            }
        }
        // Reserve before the first await. Dropping an in-flight future cannot
        // leave the gate immediately eligible for a tight retry loop.
        self.failures = self.failures.saturating_add(1);
        self.schedule(now, REQUEST_BUDGET + delay(self.failures));
        Ok(())
    }

    fn schedule(&mut self, now: Instant, wait: Duration) {
        self.not_before = now.checked_add(wait);
        if self.not_before.is_none() {
            self.blocked = true;
        }
    }

    fn complete(&mut self, now: Instant, result: &Result<usize, ExportError>) {
        match result {
            Ok(_) => self.reset(),
            Err(error) if retryable(error) => self.schedule(now, delay(self.failures)),
            Err(_) => self.blocked = true,
        }
    }

    /// Explicit operator reset after repairing configuration/schema.
    /// Does not discard any retained events.
    pub fn reset(&mut self) {
        *self = Self::default();
    }

    /// Call from the collector task, never an actor producer. The caller owns
    /// scheduling and may continue draining other worker rings between attempts.
    pub async fn attempt(&mut self, sink: &ClickHouseSink, collector: &mut Collector) -> Attempt {
        if collector.is_empty() {
            return Attempt::Deferred(Deferred::Empty);
        }
        if let Err(reason) = self.reserve(Instant::now()) {
            return Attempt::Deferred(reason);
        }
        let result = sink.flush(collector).await;
        self.complete(Instant::now(), &result);
        match result {
            Ok(count) => Attempt::Delivered(count),
            Err(error) => Attempt::Failed(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exponential_delay_is_bounded() {
        assert_eq!(delay(1), BASE);
        assert_eq!(delay(2), Duration::from_millis(500));
        assert_eq!(delay(8), CAP);
        assert_eq!(delay(u32::MAX), CAP);
        for n in 1..1000 {
            assert!(delay(n) <= delay(n + 1));
            assert!(delay(n) <= CAP);
        }
    }

    #[test]
    fn cancelled_attempt_reserves_cooldown() {
        let start = Instant::now();
        let mut gate = RetryGate::default();
        assert_eq!(gate.reserve(start), Ok(()));
        assert_eq!(
            gate.reserve(start),
            Err(Deferred::CoolingDown(REQUEST_BUDGET + BASE))
        );
        assert_eq!(gate.reserve(start + REQUEST_BUDGET + BASE), Ok(()));
        assert_eq!(gate.failures, 2);
    }

    #[test]
    fn completion_restarts_backoff_and_success_resets() {
        let start = Instant::now();
        let mut gate = RetryGate::default();
        gate.reserve(start).unwrap();
        let done = start + Duration::from_secs(1);
        gate.complete(done, &Err(ExportError::Status(503)));
        assert_eq!(gate.reserve(done), Err(Deferred::CoolingDown(BASE)));
        gate.reserve(done + BASE).unwrap();
        gate.complete(done + BASE, &Ok(1));
        assert_eq!(gate.failures, 0);
        assert_eq!(gate.reserve(done + BASE), Ok(()));
    }

    #[test]
    fn permanent_error_requires_explicit_reset() {
        let start = Instant::now();
        let mut gate = RetryGate::default();
        gate.reserve(start).unwrap();
        gate.complete(start, &Err(ExportError::Status(401)));
        assert_eq!(
            gate.reserve(start + Duration::from_secs(3600)),
            Err(Deferred::OperatorResetRequired)
        );
        gate.reset();
        assert_eq!(gate.reserve(start), Ok(()));
    }
}
