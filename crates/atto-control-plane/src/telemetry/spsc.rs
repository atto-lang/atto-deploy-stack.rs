//! Safe Rust SPSC ring on targets supporting native 64-bit atomics.
//! No unsafe code, locks, allocation after setup, or producer retry loop.
//! One mutable producer and one mutable consumer; no cloned handles.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use super::{Admission, Collector, Event, EventKind};
use super::handoff::{MAX_DRAIN, MAX_HANDOFF};
use uuid::Uuid;

// Fixed internal representation, not a wire ABI. Each slot belongs to the
// producer until tail publication, then to the consumer until head release.
struct Slot([AtomicU64; 12]);

fn halves(id: Uuid) -> [u64; 2] {
    let n = id.as_u128();
    [(n >> 64) as u64, n as u64]
}

fn uuid(high: u64, low: u64) -> Uuid {
    Uuid::from_u128((u128::from(high) << 64) | u128::from(low))
}

fn kind_code(kind: EventKind) -> u64 {
    match kind {
        EventKind::ActorSpawn => 0,
        EventKind::ActorStop => 1,
        EventKind::ActorRestart => 2,
        EventKind::MailboxDepth => 3,
        EventKind::MailboxBytes => 4,
        EventKind::CpuTimeNs => 5,
        EventKind::SuspensionTimeNs => 6,
        EventKind::RetainedBytes => 7,
        EventKind::AllocatedBytes => 8,
        EventKind::BackpressureNs => 9,
    }
}

fn decode_kind(code: u64) -> EventKind {
    match code {
        0 => EventKind::ActorSpawn,
        1 => EventKind::ActorStop,
        2 => EventKind::ActorRestart,
        3 => EventKind::MailboxDepth,
        4 => EventKind::MailboxBytes,
        5 => EventKind::CpuTimeNs,
        6 => EventKind::SuspensionTimeNs,
        7 => EventKind::RetainedBytes,
        8 => EventKind::AllocatedBytes,
        9 => EventKind::BackpressureNs,
        _ => unreachable!("published slot has a valid kind"),
    }
}

impl Slot {
    fn new() -> Self {
        Self(std::array::from_fn(|_| AtomicU64::new(0)))
    }

    fn write(&self, event: Event) {
        let [p0, p1] = halves(event.process_id);
        let [g0, g1] = halves(event.process_generation);
        let [a0, a1] = halves(event.actor_id.unwrap_or(Uuid::nil()));
        let words = [
            event.timestamp_ms,
            p0,
            p1,
            g0,
            g1,
            event.sequence,
            a0,
            a1,
            event.actor_generation.unwrap_or(0),
            kind_code(event.kind),
            event.value,
            u64::from(event.sample_weight),
        ];
        for (slot, value) in self.0.iter().zip(words) {
            slot.store(value, Ordering::Relaxed);
        }
    }

    fn read(&self) -> Event {
        let [ts, p0, p1, g0, g1, seq, a0, a1, ag, kind, value, weight] =
            std::array::from_fn(|i| self.0[i].load(Ordering::Relaxed));
        let actor = uuid(a0, a1);
        let present = !actor.is_nil();
        Event {
            timestamp_ms: ts,
            process_id: uuid(p0, p1),
            process_generation: uuid(g0, g1),
            sequence: seq,
            actor_id: present.then_some(actor),
            actor_generation: present.then_some(ag),
            kind: decode_kind(kind),
            value,
            sample_weight: weight as u32,
        }
    }
}

#[repr(align(64))]
struct Cursor(AtomicUsize);

struct Ring {
    slots: Box<[Slot]>,
    head: Cursor,
    tail: Cursor,
    producer_closed: AtomicBool,
    consumer_closed: AtomicBool,
}

impl Ring {
    fn next(&self, pos: usize) -> usize {
        if pos + 1 == self.slots.len() {
            0
        } else {
            pos + 1
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub accepted: u64,
    pub invalid: u64,
    pub full: u64,
    pub disconnected: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Emit {
    Accepted,
    Invalid,
    Full,
    Disconnected,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReceiveState {
    Open,
    Draining,
    Finished,
}

pub struct Producer {
    ring: Arc<Ring>,
    tail: usize,
    counts: Counts,
}

pub struct Consumer {
    ring: Arc<Ring>,
    head: usize,
}

pub fn channel(capacity: usize) -> Option<(Producer, Consumer)> {
    if !(1..=MAX_HANDOFF).contains(&capacity) {
        return None;
    }
    // The extra sentinel slot distinguishes full from empty.
    let ring = Arc::new(Ring {
        slots: (0..=capacity).map(|_| Slot::new()).collect(),
        head: Cursor(AtomicUsize::new(0)),
        tail: Cursor(AtomicUsize::new(0)),
        producer_closed: AtomicBool::new(false),
        consumer_closed: AtomicBool::new(false),
    });
    Some((
        Producer {
            ring: Arc::clone(&ring),
            tail: 0,
            counts: Counts::default(),
        },
        Consumer { ring, head: 0 },
    ))
}

impl Producer {
    pub fn try_emit(&mut self, event: Event) -> Emit {
        if self.ring.consumer_closed.load(Ordering::Acquire) {
            self.counts.disconnected = self.counts.disconnected.saturating_add(1);
            return Emit::Disconnected;
        }
        if !event.valid() {
            self.counts.invalid = self.counts.invalid.saturating_add(1);
            return Emit::Invalid;
        }
        let next = self.ring.next(self.tail);
        // Acquire pairs with consumer head release before slot reuse.
        if next == self.ring.head.0.load(Ordering::Acquire) {
            self.counts.full = self.counts.full.saturating_add(1);
            return Emit::Full;
        }
        self.ring.slots[self.tail].write(event);
        self.ring.tail.0.store(next, Ordering::Release);
        self.tail = next;
        self.counts.accepted = self.counts.accepted.saturating_add(1);
        Emit::Accepted
    }

    pub fn counts(&self) -> Counts {
        self.counts
    }

    /// Consume the producer and publish completion after all prior sends.
    pub fn finish(self) -> Counts {
        self.counts
    }
}

impl Drop for Producer {
    fn drop(&mut self) {
        self.ring.producer_closed.store(true, Ordering::Release);
    }
}

impl Drop for Consumer {
    fn drop(&mut self) {
        self.ring.consumer_closed.store(true, Ordering::Release);
    }
}

impl Consumer {
    /// Read closure first: observing the producer's release makes its final
    /// tail publication visible before deciding whether the ring is empty.
    pub fn state(&self) -> ReceiveState {
        if !self.ring.producer_closed.load(Ordering::Acquire) {
            return ReceiveState::Open;
        }
        if self.head == self.ring.tail.0.load(Ordering::Acquire) {
            ReceiveState::Finished
        } else {
            ReceiveState::Draining
        }
    }

    fn peek(&self) -> Option<Event> {
        // Acquire pairs with producer tail publication before reading payload.
        if self.head == self.ring.tail.0.load(Ordering::Acquire) {
            return None;
        }
        Some(self.ring.slots[self.head].read())
    }

    fn advance(&mut self) {
        self.head = self.ring.next(self.head);
        self.ring.head.0.store(self.head, Ordering::Release);
    }

    /// No slot is released until the collector accepts the complete event.
    pub fn drain(&mut self, collector: &mut Collector, budget: usize) -> usize {
        let mut moved = 0;
        while moved < budget.min(MAX_DRAIN) && collector.len() < collector.capacity {
            let Some(event) = self.peek() else {
                break;
            };
            if collector.enqueue(event) != Admission::Accepted {
                break;
            }
            self.advance();
            moved += 1;
        }
        moved
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(sequence: u64) -> Event {
        Event {
            timestamp_ms: 1_800_000_000_000,
            process_id: Uuid::from_u128(0x123456789abcdef00000000000000001),
            process_generation: Uuid::from_u128(2),
            sequence,
            actor_id: (sequence % 2 == 0).then_some(Uuid::from_u128(3)),
            actor_generation: (sequence % 2 == 0).then_some(sequence),
            kind: EventKind::MailboxDepth,
            value: u64::MAX - sequence,
            sample_weight: 1,
        }
    }

    #[test]
    fn capacity_one_wraparound_and_full_collector() {
        let (mut producer, mut consumer) = channel(1).unwrap();
        let mut collector = Collector::new(1, 1).unwrap();
        for seq in 0..1_000 {
            assert_eq!(producer.try_emit(event(seq)), Emit::Accepted);
            assert_eq!(producer.try_emit(event(seq)), Emit::Full);
            assert_eq!(consumer.drain(&mut collector, 64), 1);
            assert_eq!(collector.queue.front(), Some(&event(seq)));
            assert_eq!(consumer.drain(&mut collector, 64), 0);
            let _body = collector.prepare().unwrap();
            assert_eq!(collector.acknowledge(), 1);
        }
        assert_eq!(producer.counts().accepted, 1_000);
        assert_eq!(producer.counts().full, 1_000);
    }

    #[test]
    fn concurrent_fifo_and_full_payload() {
        const TOTAL: u64 = 100_000;
        let (mut producer, mut consumer) = channel(7).unwrap();
        std::thread::scope(|scope| {
            let writer = scope.spawn(move || {
                for seq in 0..TOTAL {
                    loop {
                        match producer.try_emit(event(seq)) {
                            Emit::Accepted => break,
                            Emit::Full => std::thread::yield_now(),
                            Emit::Invalid | Emit::Disconnected => panic!("valid event rejected"),
                        }
                    }
                }
                assert_eq!(producer.counts().accepted, TOTAL);
            });
            for seq in 0..TOTAL {
                loop {
                    if let Some(actual) = consumer.peek() {
                        assert_eq!(actual, event(seq));
                        consumer.advance();
                        break;
                    }
                    std::thread::yield_now();
                }
            }
            writer.join().unwrap();
            assert!(consumer.peek().is_none());
        });
    }

    #[test]
    fn finish_preserves_final_events_until_admitted() {
        let (mut producer, mut consumer) = channel(2).unwrap();
        assert_eq!(consumer.state(), ReceiveState::Open);
        assert_eq!(producer.try_emit(event(1)), Emit::Accepted);
        assert_eq!(producer.try_emit(event(2)), Emit::Accepted);
        assert_eq!(producer.finish().accepted, 2);
        assert_eq!(consumer.state(), ReceiveState::Draining);
        let mut collector = Collector::new(1, 1).unwrap();
        assert_eq!(consumer.drain(&mut collector, 2), 1);
        assert_eq!(consumer.state(), ReceiveState::Draining);
        assert_eq!(consumer.drain(&mut collector, 2), 0);
        let _ = collector.prepare().unwrap();
        assert_eq!(collector.acknowledge(), 1);
        assert_eq!(consumer.drain(&mut collector, 2), 1);
        assert_eq!(consumer.state(), ReceiveState::Finished);
        // Ring completion does not imply remote delivery.
        assert_eq!(collector.len(), 1);
    }

    #[test]
    fn consumer_drop_is_observable_without_waiting() {
        let (mut producer, consumer) = channel(1).unwrap();
        drop(consumer);
        assert_eq!(producer.try_emit(event(1)), Emit::Disconnected);
        assert_eq!(producer.counts().disconnected, 1);
        assert_eq!(producer.counts().accepted, 0);
    }

    #[test]
    fn invalid_does_not_publish() {
        assert!(channel(0).is_none());
        assert!(channel(MAX_HANDOFF + 1).is_none());
        let (mut producer, consumer) = channel(2).unwrap();
        let mut invalid = event(0);
        invalid.sample_weight = 0;
        assert_eq!(producer.try_emit(invalid), Emit::Invalid);
        assert!(consumer.peek().is_none());
        assert_eq!(producer.counts().invalid, 1);
    }
}
