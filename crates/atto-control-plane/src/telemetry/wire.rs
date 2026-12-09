//! Portable telemetry frame v1. No allocation on encode or decode.
//! This is a candidate wire contract, not a ClickHouse storage format.

use super::{Event, EventKind};
use uuid::Uuid;

pub const FRAME_BYTES: usize = 92;
const MAGIC: [u8; 4] = *b"AT01";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WireError {
    Length,
    Version,
    Kind,
    Reserved,
    Invalid,
}

fn code(kind: EventKind) -> u8 {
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

fn kind(code: u8) -> Result<EventKind, WireError> {
    Ok(match code {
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
        _ => return Err(WireError::Kind),
    })
}

pub fn encode(event: &Event) -> Result<[u8; FRAME_BYTES], WireError> {
    if !event.valid() {
        return Err(WireError::Invalid);
    }
    let mut out = [0; FRAME_BYTES];
    out[..4].copy_from_slice(&MAGIC);
    out[4] = code(event.kind);
    out[5] = u8::from(event.actor_id.is_some());
    out[8..16].copy_from_slice(&event.timestamp_ms.to_le_bytes());
    out[16..32].copy_from_slice(event.process_id.as_bytes());
    out[32..48].copy_from_slice(event.process_generation.as_bytes());
    out[48..56].copy_from_slice(&event.sequence.to_le_bytes());
    if let Some(id) = event.actor_id {
        out[56..72].copy_from_slice(id.as_bytes());
    }
    out[72..80].copy_from_slice(&event.actor_generation.unwrap_or(0).to_le_bytes());
    out[80..88].copy_from_slice(&event.value.to_le_bytes());
    out[88..92].copy_from_slice(&event.sample_weight.to_le_bytes());
    Ok(out)
}

pub fn decode(bytes: &[u8]) -> Result<Event, WireError> {
    if bytes.len() != FRAME_BYTES {
        return Err(WireError::Length);
    }
    if bytes[..4] != MAGIC {
        return Err(WireError::Version);
    }
    if bytes[5] > 1 || bytes[6] != 0 || bytes[7] != 0 {
        return Err(WireError::Reserved);
    }
    let read64 = |offset: usize| {
        u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
    };
    let read_id = |offset: usize| Uuid::from_bytes(bytes[offset..offset + 16].try_into().unwrap());
    let actor = read_id(56);
    let generation = read64(72);
    if bytes[5] == 0 && (!actor.is_nil() || generation != 0) {
        return Err(WireError::Invalid);
    }
    let event = Event {
        timestamp_ms: read64(8),
        process_id: read_id(16),
        process_generation: read_id(32),
        sequence: read64(48),
        actor_id: (bytes[5] == 1).then_some(actor),
        actor_generation: (bytes[5] == 1).then_some(generation),
        kind: kind(bytes[4])?,
        value: read64(80),
        sample_weight: u32::from_le_bytes(bytes[88..92].try_into().unwrap()),
    };
    if !event.valid() {
        return Err(WireError::Invalid);
    }
    Ok(event)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn portable_golden_and_invalid_frames() {
        let event = Event {
            timestamp_ms: 1,
            process_id: Uuid::from_u128(1),
            process_generation: Uuid::from_u128(2),
            sequence: u64::MAX,
            actor_id: None,
            actor_generation: None,
            kind: EventKind::MailboxDepth,
            value: 9_007_199_254_740_993,
            sample_weight: u32::MAX,
        };
        let frame = encode(&event).unwrap();
        let expected = concat!(
            "41543031030000000100000000000000",
            "00000000000000000000000000000001",
            "00000000000000000000000000000002",
            "ffffffffffffffff",
            "00000000000000000000000000000000",
            "0000000000000000",
            "0100000000002000ffffffff"
        );
        use std::fmt::Write;
        let mut hex = String::new();
        for byte in frame {
            write!(&mut hex, "{byte:02x}").unwrap();
        }
        assert_eq!(hex, expected);
        assert_eq!(decode(&frame), Ok(event));
        for len in 0..FRAME_BYTES {
            assert_eq!(decode(&frame[..len]), Err(WireError::Length));
        }
        for (offset, invalid) in [(0, 0), (4, 10), (5, 2), (6, 1), (56, 1)] {
            let mut corrupted = frame;
            corrupted[offset] = invalid;
            assert!(decode(&corrupted).is_err());
        }
    }
}
