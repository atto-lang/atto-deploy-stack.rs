//! Fixed-roster single-slot phase-one selection. The caller must supply the
//! trusted enrolled roster and authenticate each reply at the transport boundary.
//! No credential verification, dynamic membership or rollback resistance here.
use crate::quorum_acceptor::Accepted;
use anyhow::{Result, ensure};

#[derive(Clone, Copy, Debug)]
pub struct PrepareReply {
    pub authenticated: bool,
    pub domain: [u8; 16],
    pub acceptor: [u8; 16],
    pub promised: u64,
    pub accepted: Option<Accepted>,
}

/// Reject malformed or duplicate replies rather than counting them toward a
/// majority. Use the highest accepted ballot's immutable value, if present.
pub fn select_value(
    domain: [u8; 16],
    ballot: u64,
    roster: &[[u8; 16]],
    replies: &[PrepareReply],
    fallback: [u8; 32],
) -> Result<[u8; 32]> {
    ensure!(domain != [0; 16] && ballot != 0, "invalid phase-one scope");
    ensure!(
        (3..=31).contains(&roster.len()),
        "invalid fixed roster size"
    );
    let mut members = std::collections::BTreeSet::new();
    for id in roster {
        ensure!(
            *id != [0; 16] && members.insert(*id),
            "invalid roster member"
        );
    }
    ensure!(
        replies.len() > roster.len() / 2 && replies.len() <= roster.len(),
        "missing majority or excessive replies"
    );
    let mut seen = std::collections::BTreeSet::new();
    let mut accepted = std::collections::BTreeMap::new();
    for reply in replies {
        ensure!(
            reply.authenticated && reply.domain == domain && reply.promised == ballot,
            "untrusted or mismatched prepare reply"
        );
        ensure!(
            members.contains(&reply.acceptor) && seen.insert(reply.acceptor),
            "unknown or duplicate acceptor"
        );
        if let Some(previous) = reply.accepted {
            ensure!(
                previous.ballot != 0 && previous.ballot <= ballot,
                "invalid accepted ballot"
            );
            if let Some(prior) = accepted.insert(previous.ballot, previous.value) {
                ensure!(prior == previous.value, "conflicting accepted values");
            }
        }
    }
    Ok(accepted
        .last_key_value()
        .map_or(fallback, |(_, value)| *value))
}

#[cfg(test)]
mod tests {
    use super::*;
    const ROSTER: [[u8; 16]; 3] = [[1; 16], [2; 16], [3; 16]];
    fn reply(id: u8, accepted: Option<Accepted>) -> PrepareReply {
        PrepareReply {
            authenticated: true,
            domain: [9; 16],
            acceptor: [id; 16],
            promised: u64::MAX,
            accepted,
        }
    }
    #[test]
    fn choose_highest_unsigned_and_reject_duplicate_or_wrong_scope() {
        let a = reply(
            1,
            Some(Accepted {
                ballot: 1,
                value: [1; 32],
            }),
        );
        let b = reply(
            2,
            Some(Accepted {
                ballot: 1u64 << 63,
                value: [2; 32],
            }),
        );
        assert_eq!(
            select_value([9; 16], u64::MAX, &ROSTER, &[a, b], [3; 32]).unwrap(),
            [2; 32]
        );
        assert!(select_value([9; 16], u64::MAX, &ROSTER, &[a, a], [3; 32]).is_err());
        assert!(select_value([8; 16], u64::MAX, &ROSTER, &[a, b], [3; 32]).is_err());
        assert!(select_value([9; 16], u64::MAX, &ROSTER, &[a], [3; 32]).is_err());
        let conflict = reply(
            3,
            Some(Accepted {
                ballot: 1,
                value: [4; 32],
            }),
        );
        assert!(select_value([9; 16], u64::MAX, &ROSTER, &[a, b, conflict], [3; 32]).is_err());
    }
    #[test]
    fn fallback_only_without_accepted_value() {
        let a = reply(1, None);
        let b = reply(2, None);
        assert_eq!(
            select_value([9; 16], u64::MAX, &ROSTER, &[a, b], [7; 32]).unwrap(),
            [7; 32]
        );
        let mut wrong = b;
        wrong.authenticated = false;
        assert!(select_value([9; 16], u64::MAX, &ROSTER, &[a, wrong], [7; 32]).is_err());
        wrong = b;
        wrong.promised = 1;
        assert!(select_value([9; 16], u64::MAX, &ROSTER, &[a, wrong], [7; 32]).is_err());
    }
}
