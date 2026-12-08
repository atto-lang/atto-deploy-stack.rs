//! Structural phase-one validation for one fixed, externally enrolled slot.
//! Ed25519 response authentication with a fixed, externally trusted key roster.
//! Not a Byzantine consensus or dynamic membership protocol.
use crate::quorum_acceptor::Accepted;
use std::collections::{BTreeMap, BTreeSet};
use sha2::{Digest, Sha256};
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};

pub const MAX_MEMBERS: usize = 255;
pub type Member = [u8; 16];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Membership {
    domain: [u8; 16],
    members: BTreeMap<Member, [u8; 32]>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Promise {
    pub domain: [u8; 16],
    pub member: Member,
    pub ballot: u64,
    pub accepted: Option<Accepted>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SignedPromise {
    pub promise: Promise,
    pub signature: [u8; 64],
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
    pub fn new(domain: [u8; 16], members: &[(Member, [u8; 32])]) -> Result<Self, QuorumReject> {
        if domain == [0; 16] || members.is_empty() || members.len() > MAX_MEMBERS
            || members.iter().any(|(id, key)| *id == [0; 16] || *key == [0; 32])
        {
            return Err(QuorumReject::InvalidMembership);
        }
        let unique: BTreeMap<_, _> = members.iter().copied().collect();
        let unique_keys: BTreeSet<_> = members.iter().map(|(_, key)| *key).collect();
        if unique.len() != members.len() || unique_keys.len() != members.len() {
            return Err(QuorumReject::InvalidMembership);
        }
        Ok(Self { domain, members: unique })
    }

    pub fn domain(&self) -> [u8; 16] {
        self.domain
    }

    pub fn contains(&self, member: &Member) -> bool {
        self.members.contains_key(member)
    }

    /// Canonical roster commitment, independent of enrollment order.
    /// Provisioning must distribute the same domain and roster to every node.
    pub fn fingerprint(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"atto.quorum.membership.v2\0");
        hash.update(self.domain);
        hash.update((self.members.len() as u16).to_be_bytes());
        for (member, key) in &self.members {
            hash.update(member);
            hash.update(key);
        }
        hash.finalize().into()
    }

    /// Canonical, domain-separated Ed25519 response transcript.
    pub fn promise_transcript(&self, reply: &Promise) -> Vec<u8> {
        let mut bytes = b"atto.quorum.prepare.v2\0".to_vec();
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

    pub(crate) fn matches_signer(&self, member: &Member, key: &Ed25519KeyPair) -> bool {
        self.members.get(member).is_some_and(|expected| expected.as_slice() == key.public_key().as_ref())
    }

    pub(crate) fn sign_committed(&self, reply: Promise, key: &Ed25519KeyPair) -> Result<SignedPromise, QuorumReject> {
        if reply.domain != self.domain || !self.matches_signer(&reply.member, key) {
            return Err(QuorumReject::Unauthenticated);
        }
        let sig = key.sign(&self.promise_transcript(&reply));
        let mut signature = [0; 64];
        signature.copy_from_slice(sig.as_ref());
        Ok(SignedPromise { promise: reply, signature })
    }

    pub fn verify_promise(&self, signed: &SignedPromise) -> bool {
        let reply = &signed.promise;
        reply.domain == self.domain && self.members.get(&reply.member).is_some_and(|key| {
            UnparsedPublicKey::new(&ED25519, key)
                .verify(&self.promise_transcript(reply), &signed.signature).is_ok()
        })
    }

    /// Verify every response with its enrolled public key, then select safely.
    pub fn select(
        &self,
        ballot: u64,
        fresh: [u8; 32],
        replies: &[SignedPromise],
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
        for signed in replies {
            let r = &signed.promise;
            if r.domain != self.domain {
                return Err(QuorumReject::WrongDomain);
            }
            if r.ballot != ballot {
                return Err(QuorumReject::WrongBallot);
            }
            if !self.members.contains_key(&r.member) {
                return Err(QuorumReject::UnknownMember);
            }
            if !seen.insert(r.member) {
                return Err(QuorumReject::DuplicateMember);
            }
            if !self.verify_promise(signed) {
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
pub(crate) fn test_key(id: u8) -> Ed25519KeyPair {
    Ed25519KeyPair::from_seed_unchecked(&[id; 32]).unwrap()
}

#[cfg(test)]
pub(crate) fn test_membership(domain: [u8; 16], ids: &[u8]) -> Membership {
    let entries: Vec<_> = ids.iter().map(|id| {
        let key = test_key(*id);
        let mut public = [0; 32];
        public.copy_from_slice(key.public_key().as_ref());
        ([*id; 16], public)
    }).collect();
    Membership::new(domain, &entries).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    const D: [u8; 16] = [9; 16];
    const B: u64 = 131073;

    fn reply(m: &Membership, id: u8, accepted: Option<Accepted>) -> SignedPromise {
        m.sign_committed(Promise { domain: D, member: [id;16], ballot: B, accepted }, &test_key(id)).unwrap()
    }

    #[test]
    fn roster_commitment_binds_keys_and_is_order_independent() {
        let m = test_membership(D, &[1,2,3]);
        assert_eq!(m.fingerprint(), test_membership(D, &[3,1,2]).fingerprint());
        assert_eq!(m.fingerprint(), [0x35, 0x75, 0x2b, 0x9b, 0xe8, 0xf7, 0xeb, 0x51, 0x2c, 0x57, 0x3a, 0x62, 0xa5, 0xca, 0xec, 0xb5, 0x7d, 0x79, 0xeb, 0x69, 0xbb, 0x98, 0xe6, 0x23, 0x1f, 0xa4, 0xbb, 0x56, 0x88, 0x11, 0x22, 0x23]);
        let vector = m.sign_committed(Promise { domain: D, member: [1;16], ballot: 65537, accepted: None }, &test_key(1)).unwrap();
        assert_eq!(vector.signature, [0x36, 0x42, 0x0d, 0x16, 0xc6, 0xa3, 0xca, 0x27, 0x3e, 0xe9, 0x7d, 0x8d, 0x76, 0x40, 0xdc, 0x54, 0xd1, 0xa1, 0x03, 0x25, 0xd9, 0x69, 0x5e, 0x83, 0xc3, 0xb9, 0x40, 0x5b, 0xa4, 0x8c, 0xb5, 0xb5, 0x61, 0x95, 0xb2, 0xff, 0xc6, 0xea, 0x25, 0x01, 0xfc, 0xdf, 0xe7, 0x6a, 0x42, 0x23, 0x12, 0xb7, 0x0a, 0xa8, 0x0e, 0xb9, 0xbf, 0xc8, 0x21, 0xe8, 0xb4, 0xbe, 0x26, 0x57, 0x93, 0x9f, 0xd7, 0x07]);
        assert_ne!(m.fingerprint(), test_membership(D, &[1,2,4]).fingerprint());
        let mut entries: Vec<_> = m.members.iter().map(|(id, key)| (*id, *key)).collect();
        entries[0].1 = entries[1].1;
        assert_eq!(Membership::new(D, &entries), Err(QuorumReject::InvalidMembership));
        let mut replacement = [0;32];
        replacement.copy_from_slice(test_key(5).public_key().as_ref());
        entries[0].1 = replacement;
        let altered = Membership::new(D, &entries).unwrap();
        assert_ne!(m.fingerprint(), altered.fingerprint());
        assert!(!altered.verify_promise(&reply(&m, 2, None)));
    }

    #[test]
    fn authentic_quorum_selects_highest_and_rejects_tampering() {
        let m = test_membership(D, &[1,2,3]);
        let a = reply(&m, 1, Some(Accepted { ballot: 65537, value: [1;32] }));
        let b = reply(&m, 2, Some(Accepted { ballot: 65538, value: [2;32] }));
        assert_eq!(m.select(B, [9;32], &[a,b]), Ok([2;32]));
        assert_eq!(m.select(B, [9;32], &[b,a]), Ok([2;32]));
        assert_eq!(m.select(B, [9;32], &[a,a]), Err(QuorumReject::DuplicateMember));
        assert_eq!(m.select(B, [9;32], &[a]), Err(QuorumReject::InsufficientQuorum));
        let mut bad = b;
        bad.signature[0] ^= 1;
        assert_eq!(m.select(B, [9;32], &[a,bad]), Err(QuorumReject::Unauthenticated));
        bad = b;
        bad.promise.accepted = None;
        assert_eq!(m.select(B, [9;32], &[a,bad]), Err(QuorumReject::Unauthenticated));
        let conflict = reply(&m, 2, Some(Accepted { ballot: 65537, value: [3;32] }));
        assert_eq!(m.select(B, [9;32], &[a,conflict]), Err(QuorumReject::ConflictingAccepted));
        let unknown = reply(&test_membership(D, &[1,2,4]), 4, None);
        assert_eq!(m.select(B, [9;32], &[a,unknown]), Err(QuorumReject::UnknownMember));
        let mut wrong = b;
        wrong.promise.domain = [8;16];
        assert_eq!(m.select(B, [9;32], &[a,wrong]), Err(QuorumReject::WrongDomain));
        wrong = b;
        wrong.promise.ballot = B+1;
        assert_eq!(m.select(B, [9;32], &[a,wrong]), Err(QuorumReject::WrongBallot));
        let malformed = reply(&m, 2, Some(Accepted { ballot: B+1, value: [2;32] }));
        assert_eq!(m.select(B, [9;32], &[a,malformed]), Err(QuorumReject::InvalidAccepted));
        assert_eq!(m.select(B, [9;32], &[reply(&m, 1, None),reply(&m, 2, None)]), Ok([9;32]));
    }
}
