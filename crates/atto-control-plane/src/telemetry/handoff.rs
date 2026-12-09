//! Single-producer/single-consumer bounded handoff reference.
//! A producer never waits for the collector or performs network I/O.
//! Contention drops the newest event; this is not a lock-free algorithm.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, TryLockError};

use super::{Admission, Collector, Event};

pub const MAX_HANDOFF: usize = 4_096;
pub const MAX_DRAIN: usize = 64;

struct Ring {
    events: VecDeque<Event>,
    capacity: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProducerCounters {
    pub accepted: u64,
    pub invalid: u64,
    pub full: u64,
    pub contended: u64,
    pub poisoned: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Emit {
    Accepted,
    Invalid,
    Full,
    Contended,
    Poisoned,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Drain {
    Moved(usize),
    Contended,
    Poisoned,
}

pub struct Producer {
    ring: Arc<Mutex<Ring>>,
    counters: ProducerCounters,
}

pub struct Consumer {
    ring: Arc<Mutex<Ring>>,
}

/// Allocation occurs at setup only; neither handle implements Clone.
pub fn handoff(capacity: usize) -> Option<(Producer, Consumer)> {
    if !(1..=MAX_HANDOFF).contains(&capacity) {
        return None;
    }
    let ring = Arc::new(Mutex::new(Ring {
        events: VecDeque::with_capacity(capacity),
        capacity,
    }));
    Some((
        Producer {
            ring: Arc::clone(&ring),
            counters: ProducerCounters::default(),
        },
        Consumer { ring },
    ))
}

impl Producer {
    /// The caller owns this producer and reads its counters without locking.
    /// On contention or saturation, reject the newest event.
    pub fn try_emit(&mut self, event: Event) -> Emit {
        let result = if !event.valid() {
            Emit::Invalid
        } else {
            match self.ring.try_lock() {
                Ok(mut ring) => {
                    if ring.events.len() == ring.capacity {
                        Emit::Full
                    } else {
                        ring.events.push_back(event);
                        Emit::Accepted
                    }
                }
                Err(TryLockError::WouldBlock) => Emit::Contended,
                Err(TryLockError::Poisoned(_)) => Emit::Poisoned,
            }
        };
        let counter = match result {
            Emit::Accepted => &mut self.counters.accepted,
            Emit::Invalid => &mut self.counters.invalid,
            Emit::Full => &mut self.counters.full,
            Emit::Contended => &mut self.counters.contended,
            Emit::Poisoned => &mut self.counters.poisoned,
        };
        *counter = counter.saturating_add(1);
        result
    }

    pub fn counters(&self) -> ProducerCounters {
        self.counters
    }
}

impl Consumer {
    /// No event is removed until collector admission succeeds. A full
    /// collector retains the queued prefix in the handoff. No await under lock.
    pub fn try_drain(&mut self, collector: &mut Collector, budget: usize) -> Drain {
        let mut ring = match self.ring.try_lock() {
            Ok(ring) => ring,
            Err(TryLockError::WouldBlock) => return Drain::Contended,
            Err(TryLockError::Poisoned(_)) => return Drain::Poisoned,
        };
        let mut moved = 0;
        while moved < budget.min(MAX_DRAIN) && collector.len() < collector.capacity {
            let Some(event) = ring.events.front().copied() else {
                break;
            };
            if collector.enqueue(event) != Admission::Accepted {
                break;
            }
            let _ = ring.events.pop_front();
            moved += 1;
        }
        Drain::Moved(moved)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::telemetry::EventKind;
    use uuid::Uuid;

    fn event(sequence: u64) -> Event {
        Event {
            timestamp_ms: 1_800_000_000_000,
            process_id: Uuid::from_u128(1),
            process_generation: Uuid::from_u128(2),
            sequence,
            actor_id: None,
            actor_generation: None,
            kind: EventKind::MailboxDepth,
            value: 1,
            sample_weight: 1,
        }
    }

    #[test]
    fn full_collector_preserves_fifo_and_retry_prefix() {
        let (mut producer, mut consumer) = handoff(2).unwrap();
        let mut collector = Collector::new(1, 1).unwrap();
        assert_eq!(producer.try_emit(event(1)), Emit::Accepted);
        assert_eq!(producer.try_emit(event(2)), Emit::Accepted);
        assert_eq!(producer.try_emit(event(3)), Emit::Full);
        assert_eq!(consumer.try_drain(&mut collector, 0), Drain::Moved(0));
        assert_eq!(consumer.try_drain(&mut collector, 2), Drain::Moved(1));
        let batch = collector.prepare().unwrap();
        assert_eq!(consumer.try_drain(&mut collector, 2), Drain::Moved(0));
        assert_eq!(collector.prepare().unwrap(), batch);
        assert_eq!(collector.acknowledge(), 1);
        assert_eq!(consumer.try_drain(&mut collector, 2), Drain::Moved(1));
        assert_eq!(collector.queue.front(), Some(&event(2)));
        assert_eq!(producer.counters().full, 1);
    }

    #[test]
    fn contention_never_waits_and_does_not_mutate_queue() {
        let (mut producer, consumer) = handoff(2).unwrap();
        let held = consumer.ring.lock().unwrap();
        assert_eq!(producer.try_emit(event(1)), Emit::Contended);
        assert!(held.events.is_empty());
        drop(held);
        assert_eq!(producer.try_emit(event(2)), Emit::Accepted);
        assert_eq!(producer.counters().contended, 1);
    }

    #[test]
    fn invalid_and_bounds() {
        assert!(handoff(0).is_none());
        assert!(handoff(MAX_HANDOFF + 1).is_none());
        let (mut producer, mut consumer) = handoff(MAX_HANDOFF).unwrap();
        let mut invalid = event(0);
        invalid.sample_weight = 0;
        assert_eq!(producer.try_emit(invalid), Emit::Invalid);
        for seq in 0..100 {
            assert_eq!(producer.try_emit(event(seq)), Emit::Accepted);
        }
        let mut collector = Collector::new(100, 100).unwrap();
        assert_eq!(
            consumer.try_drain(&mut collector, usize::MAX),
            Drain::Moved(MAX_DRAIN)
        );
        assert_eq!(producer.counters().invalid, 1);
    }

    #[test]
    fn poisoned_queue_fails_closed() {
        let (mut producer, mut consumer) = handoff(1).unwrap();
        let ring = Arc::clone(&consumer.ring);
        assert!(
            std::thread::spawn(move || {
                let _held = ring.lock().unwrap();
                panic!("controlled poison");
            })
            .join()
            .is_err()
        );
        assert_eq!(producer.try_emit(event(0)), Emit::Poisoned);
        let mut collector = Collector::new(1, 1).unwrap();
        assert_eq!(consumer.try_drain(&mut collector, 1), Drain::Poisoned);
        assert_eq!(producer.counters().poisoned, 1);
    }
}
