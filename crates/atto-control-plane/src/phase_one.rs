//! Structural phase-one validation for one fixed, externally enrolled slot.
//! Authentication is delegated to the trusted caller's verifier; this is NOT
//! a cryptographic implementation or a dynamic membership protocol.
use crate::quorum_acceptor::Accepted;
use std::collections::{BTreeMap, BTreeSet};
use sha2::{Digest, Sha256};

pub const MAX_MEMBERS: usize = 255;
pub type Member = [u8; 16];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Membership {
    domain: [u8; 16],
    members: BTreeSet<Member>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Promise {
    pub domain: [u8; 16],
    pub member: Member,
    pub ballot: u64,
    pub accepted: Option<Accepted>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuorumReject {
    InvalidMembership,
    InvalidBallot,
    InsufficientQuorum,
    UnknownMember,
    DuplicateMember,
    WrongDomain,
    WrongBallot,
    Unauthenticated,
    InvalidAccepted,
    ConflictingAccepted,
}

impl Membership {
    /// Provisioned membership MUST be identical at all proposers in the domain.
    /// Domain identifies a fixed single slot, not just a cluster name.
    pub fn new(domain: [u8; 16], members: &[Member]) -> Result<Self, QuorumReject> {
        if domain == [0; 16] || members.is_empty() || members.len() > MAX_MEMBERS
            || members.iter().any(|m| *m == [0; 16])
        {
            return Err(QuorumReject::InvalidMembership);
        }
        let unique: BTreeSet<_> = members.iter().copied().collect();
        if unique.len() != members.len() {
            return Err(QuorumReject::InvalidMembership);
        }
        Ok(Self { domain, members: unique })
    }

    pub fn domain(&self) -> [u8; 16] {
        self.domain
    }

    pub fn contains(&self, member: &Member) -> bool {
        self.members.contains(member)
    }

    /// Canonical roster commitment, independent of enrollment order.
    /// Provisioning must distribute the same domain and roster to every node.
    pub fn fingerprint(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"atto.quorum.membership.v1\0");
        hash.update(self.domain);
        hash.update((self.members.len() as u16).to_be_bytes());
        for member in &self.members {
            hash.update(member);
        }
        hash.finalize().into()
    }

    /// Canonical transcript for an external signature or MAC verifier.
    /// No signing key or cryptographic authentication is implemented here.
    pub fn promise_transcript(&self, reply: &Promise) -> Vec<u8> {
        let mut bytes = b"atto.quorum.prepare.v1\0".to_vec();
        bytes.extend_from_slice(&self.fingerprint());
        bytes.extend_from_slice(&reply.domain);
        bytes.extend_from_slice(&reply.member);
        bytes.extend_from_slice(&reply.ballot.to_be_bytes());
        match reply.accepted {
            None => bytes.push(0),
            Some(a) => {
                bytes.push(1);
                bytes.extend_from_slice(&a.ballot.to_be_bytes());
                bytes.extend_from_slice(&a.value);
            }
        }
        bytes
    }

    /// The verifier MUST authenticate all promise fields and the peer identity
    /// from a durable prepare response, not merely a connected socket.
    /// No supplied response is ignored: malformed or duplicate data fails closed.
    pub fn select(
        &self,
        ballot: u64,
        fresh: [u8; 32],
        replies: &[Promise],
        mut verify: impl FnMut(&Promise) -> bool,
    ) -> Result<[u8; 32], QuorumReject> {
        if ballot == 0 || ballot >> 16 == 0 || ballot as u16 == 0 {
            return Err(QuorumReject::InvalidBallot);
        }
        if replies.len() <= self.members.len() / 2 {
            return Err(QuorumReject::InsufficientQuorum);
        }
        if replies.len() > self.members.len() {
            return Err(QuorumReject::DuplicateMember);
        }
        let mut seen = BTreeSet::new();
        let mut accepted = BTreeMap::new();
        for r in replies {
            if r.domain != self.domain {
                return Err(QuorumReject::WrongDomain);
            }
            if r.ballot != ballot {
                return Err(QuorumReject::WrongBallot);
            }
            if !self.members.contains(&r.member) {
                return Err(QuorumReject::UnknownMember);
            }
            if !seen.insert(r.member) {
                return Err(QuorumReject::DuplicateMember);
            }
            if !verify(r) {
                return Err(QuorumReject::Unauthenticated);
            }
            if let Some(a) = r.accepted {
                if a.ballot == 0 || a.ballot >> 16 == 0 || a.ballot as u16 == 0
                    || a.ballot > ballot
                {
                    return Err(QuorumReject::InvalidAccepted);
                }
                if let Some(prior) = accepted.insert(a.ballot, a.value) {
                    if prior != a.value {
                        return Err(QuorumReject::ConflictingAccepted);
                    }
                }
            }
        }
        Ok(accepted.last_key_value().map_or(fresh, |(_, v)| *v))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const D: [u8; 16] = [9; 16];
    const B: u64 = 131073;

    fn membership() -> Membership {
        Membership::new(D, &[[1; 16], [2; 16], [3; 16]]).unwrap()
    }

    fn reply(member: u8, accepted: Option<Accepted>) -> Promise {
        Promise { domain: D, member: [member; 16], ballot: B, accepted }
    }

    #[test]
    fn roster_fingerprint_and_transcript_bind_scope() {
        let a = membership();
        let b = Membership::new(D, &[[3;16], [1;16], [2;16]]).unwrap();
        let c = Membership::new(D, &[[1;16], [2;16], [4;16]]).unwrap();
        assert_eq!(a.fingerprint(), b.fingerprint());
        // Independent Python/Node/Java SHA-256 reference vector.
        assert_eq!(Membership::new([1; 16], &[[1; 16], [2; 16], [3; 16]]).unwrap().fingerprint(), [0x0a, 0x4a, 0x73, 0x4d, 0x1f, 0x41, 0x0c, 0x50, 0xf8, 0xa0, 0xfa, 0xf1, 0x62, 0xb2, 0xbb, 0xae, 0x56, 0x02, 0xd5, 0x06, 0x7e, 0x96, 0x83, 0x69, 0xa4, 0x39, 0x2e, 0xfc, 0x99, 0xd0, 0x64, 0x81]);
        assert_ne!(a.fingerprint(), c.fingerprint());
        assert_ne!(a.fingerprint(), Membership::new([8;16], &[[1;16], [2;16], [3;16]]).unwrap().fingerprint());
        let r = reply(1, None);
        assert_eq!(a.promise_transcript(&r), b.promise_transcript(&r));
        assert_ne!(a.promise_transcript(&r), c.promise_transcript(&r));
        assert_ne!(a.promise_transcript(&r), a.promise_transcript(&reply(2, None)));
        assert_ne!(a.promise_transcript(&r), a.promise_transcript(&reply(1, Some(Accepted { ballot: 65537, value: [0;32] }))));
    }

    #[test]
    fn highest_accepted_value_is_order_independent() {
        let m = membership();
        let a = reply(1, Some(Accepted { ballot: 65537, value: [1; 32] }));
        let b = reply(2, Some(Accepted { ballot: 65538, value: [2; 32] }));
        for replies in [[a,b], [b,a]] {
            assert_eq!(m.select(B, [9; 32], &replies, |_| true), Ok([2; 32]));
        }
        assert_eq!(m.select(B, [9; 32], &[reply(1,None), reply(2,None)], |_| true), Ok([9; 32]));
    }

    #[test]
    fn rejects_duplicates_unknown_and_unauthenticated() {
        let m = membership();
        let a = reply(1,None);
        assert_eq!(m.select(B,[0;32], &[a,a], |_| true), Err(QuorumReject::DuplicateMember));
        assert_eq!(m.select(B,[0;32], &[a,reply(4,None)], |_| true), Err(QuorumReject::UnknownMember));
        assert_eq!(m.select(B,[0;32], &[a,reply(2,None)], |r| r.member != [2;16]), Err(QuorumReject::Unauthenticated));
        assert_eq!(m.select(B,[0;32], &[a], |_| true), Err(QuorumReject::InsufficientQuorum));
    }

    #[test]
    fn rejects_wrong_scope_and_inconsistent_history() {
        let m = membership();
        let a = reply(1,Some(Accepted { ballot:65537, value:[1;32] }));
        let mut b = reply(2,Some(Accepted { ballot:65537, value:[2;32] }));
        assert_eq!(m.select(B,[0;32], &[a,b], |_| true), Err(QuorumReject::ConflictingAccepted));
        b.domain = [8;16];
        assert_eq!(m.select(B,[0;32], &[a,b], |_| true), Err(QuorumReject::WrongDomain));
        b.domain = D;
        b.ballot = B-1;
        assert_eq!(m.select(B,[0;32], &[a,b], |_| true), Err(QuorumReject::WrongBallot));
        b.ballot = B;
        b.accepted = Some(Accepted { ballot:B+1, value:[2;32] });
        assert_eq!(m.select(B,[0;32], &[a,b], |_| true), Err(QuorumReject::InvalidAccepted));
    }
}
