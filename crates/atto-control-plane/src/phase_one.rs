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
    proposers: BTreeMap<u16, [u8; 32]>,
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
pub struct SignedPrepare {
    pub domain: [u8; 16],
    pub roster: [u8; 32],
    pub ballot: u64,
    pub signature: [u8; 64],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SignedAccept {
    pub domain: [u8; 16],
    pub roster: [u8; 32],
    pub ballot: u64,
    pub value: [u8; 32],
    pub signature: [u8; 64],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SignedReceipt {
    pub domain: [u8; 16],
    pub roster: [u8; 32],
    pub member: Member,
    pub ballot: u64,
    pub value: [u8; 32],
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
    pub fn new(domain: [u8; 16], members: &[(Member, [u8; 32])], proposers: &[(u16, [u8; 32])]) -> Result<Self, QuorumReject> {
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
        if proposers.is_empty() || proposers.len() > MAX_MEMBERS
            || proposers.iter().any(|(id, key)| *id == 0 || *key == [0; 32])
        {
            return Err(QuorumReject::InvalidMembership);
        }
        let proposer_map: BTreeMap<_, _> = proposers.iter().copied().collect();
        let proposer_keys: BTreeSet<_> = proposers.iter().map(|(_, key)| *key).collect();
        if proposer_map.len() != proposers.len() || proposer_keys.len() != proposers.len()
            || proposer_keys.iter().any(|key| unique_keys.contains(key))
        {
            return Err(QuorumReject::InvalidMembership);
        }
        Ok(Self { domain, members: unique, proposers: proposer_map })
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
        hash.update(b"atto.quorum.membership.v3\0");
        hash.update(self.domain);
        hash.update((self.members.len() as u16).to_be_bytes());
        for (member, key) in &self.members {
            hash.update(member);
            hash.update(key);
        }
        hash.update((self.proposers.len() as u16).to_be_bytes());
        for (id, key) in &self.proposers {
            hash.update(id.to_be_bytes());
            hash.update(key);
        }
        hash.finalize().into()
    }

    pub fn contains_proposer(&self, id: u16) -> bool {
        self.proposers.contains_key(&id)
    }

    fn prepare_request_transcript(&self, request: &SignedPrepare) -> Vec<u8> {
        let mut bytes = b"atto.quorum.prepare-request.v1\0".to_vec();
        bytes.extend_from_slice(&request.roster);
        bytes.extend_from_slice(&request.domain);
        bytes.extend_from_slice(&request.ballot.to_be_bytes());
        bytes
    }

    pub(crate) fn matches_proposer(&self, id: u16, key: &Ed25519KeyPair) -> bool {
        self.proposers.get(&id).is_some_and(|expected| expected.as_slice() == key.public_key().as_ref())
    }

    pub(crate) fn sign_prepare(&self, ballot: u64, key: &Ed25519KeyPair) -> Result<SignedPrepare, QuorumReject> {
        if ballot >> 16 == 0 || !self.matches_proposer(ballot as u16, key)
        {
            return Err(QuorumReject::Unauthenticated);
        }
        let mut request = SignedPrepare { domain: self.domain, roster: self.fingerprint(), ballot, signature: [0; 64] };
        let sig = key.sign(&self.prepare_request_transcript(&request));
        request.signature.copy_from_slice(sig.as_ref());
        Ok(request)
    }

    pub fn verify_prepare(&self, request: &SignedPrepare) -> bool {
        request.domain == self.domain && request.roster == self.fingerprint()
            && request.ballot >> 16 != 0
            && self.proposers.get(&(request.ballot as u16)).is_some_and(|key| {
                UnparsedPublicKey::new(&ED25519, key)
                    .verify(&self.prepare_request_transcript(request), &request.signature).is_ok()
            })
    }

    fn accept_transcript(request: &SignedAccept) -> Vec<u8> {
        let mut bytes = b"atto.quorum.accept-request.v1\0".to_vec();
        bytes.extend_from_slice(&request.roster);
        bytes.extend_from_slice(&request.domain);
        bytes.extend_from_slice(&request.ballot.to_be_bytes());
        bytes.extend_from_slice(&request.value);
        bytes
    }

    /// Only a durable, immutable bound proposal is eligible for signing.
    pub fn sign_accept(&self, proposal: &crate::ballot_allocator::BoundProposal, key: &Ed25519KeyPair) -> Result<SignedAccept, QuorumReject> {
        if proposal.domain() != self.domain || proposal.roster() != self.fingerprint()
            || proposal.ballot() >> 16 == 0 || !self.matches_proposer(proposal.ballot() as u16, key)
        {
            return Err(QuorumReject::Unauthenticated);
        }
        let mut request = SignedAccept {
            domain: self.domain, roster: self.fingerprint(), ballot: proposal.ballot(),
            value: proposal.value(), signature: [0;64],
        };
        let signature = key.sign(&Self::accept_transcript(&request));
        request.signature.copy_from_slice(signature.as_ref());
        Ok(request)
    }

    pub fn verify_accept(&self, request: &SignedAccept) -> bool {
        request.domain == self.domain && request.roster == self.fingerprint()
            && request.ballot >> 16 != 0
            && self.proposers.get(&(request.ballot as u16)).is_some_and(|key| {
                UnparsedPublicKey::new(&ED25519, key)
                    .verify(&Self::accept_transcript(request), &request.signature).is_ok()
            })
    }

    fn receipt_transcript(receipt: &SignedReceipt) -> Vec<u8> {
        let mut bytes = b"atto.quorum.accept-receipt.v1\0".to_vec();
        bytes.extend_from_slice(&receipt.roster);
        bytes.extend_from_slice(&receipt.domain);
        bytes.extend_from_slice(&receipt.member);
        bytes.extend_from_slice(&receipt.ballot.to_be_bytes());
        bytes.extend_from_slice(&receipt.value);
        bytes
    }

    pub(crate) fn sign_receipt(&self, member: Member, accepted: Accepted, key: &Ed25519KeyPair) -> Result<SignedReceipt, QuorumReject> {
        if !self.matches_signer(&member, key) || accepted.ballot >> 16 == 0
            || !self.contains_proposer(accepted.ballot as u16)
        {
            return Err(QuorumReject::Unauthenticated);
        }
        let mut receipt = SignedReceipt {
            domain: self.domain, roster: self.fingerprint(), member,
            ballot: accepted.ballot, value: accepted.value, signature: [0;64],
        };
        let signature = key.sign(&Self::receipt_transcript(&receipt));
        receipt.signature.copy_from_slice(signature.as_ref());
        Ok(receipt)
    }

    pub fn verify_receipt(&self, receipt: &SignedReceipt) -> bool {
        receipt.domain == self.domain && receipt.roster == self.fingerprint()
            && receipt.ballot >> 16 != 0 && self.contains_proposer(receipt.ballot as u16)
            && self.members.get(&receipt.member).is_some_and(|key| {
                UnparsedPublicKey::new(&ED25519, key)
                    .verify(&Self::receipt_transcript(receipt), &receipt.signature).is_ok()
            })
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

    /// A historical decision certificate, not proof of current ownership.
    /// Every receipt must attest the same ballot and value; no duplicate votes.
    pub fn verify_decision(&self, ballot: u64, value: [u8; 32], receipts: &[SignedReceipt]) -> Result<(), QuorumReject> {
        if ballot >> 16 == 0 || !self.contains_proposer(ballot as u16) {
            return Err(QuorumReject::InvalidBallot);
        }
        if receipts.len() <= self.members.len() / 2 {
            return Err(QuorumReject::InsufficientQuorum);
        }
        if receipts.len() > self.members.len() {
            return Err(QuorumReject::DuplicateMember);
        }
        let mut seen = BTreeSet::new();
        for receipt in receipts {
            if receipt.domain != self.domain || receipt.roster != self.fingerprint() {
                return Err(QuorumReject::WrongDomain);
            }
            if receipt.ballot != ballot {
                return Err(QuorumReject::WrongBallot);
            }
            if receipt.value != value {
                return Err(QuorumReject::ConflictingAccepted);
            }
            if !seen.insert(receipt.member) {
                return Err(QuorumReject::DuplicateMember);
            }
            if !self.verify_receipt(receipt) {
                return Err(QuorumReject::Unauthenticated);
            }
        }
        Ok(())
    }

    /// Verify every response with its enrolled public key, then select safely.
    pub fn select(
        &self,
        ballot: u64,
        fresh: [u8; 32],
        replies: &[SignedPromise],
    ) -> Result<[u8; 32], QuorumReject> {
        if ballot >> 16 == 0 || !self.contains_proposer(ballot as u16) {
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
                if a.ballot >> 16 == 0 || !self.contains_proposer(a.ballot as u16)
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
    Membership::new(domain, &entries, &test_proposers()).unwrap()
}

#[cfg(test)]
fn test_proposers() -> Vec<(u16, [u8; 32])> {
    [1u16, 2, 3, 4, 7, 8, u16::MAX].into_iter().enumerate().map(|(i,id)| {
        let mut public = [0; 32];
        public.copy_from_slice(test_key(20 + i as u8).public_key().as_ref());
        (id, public)
    }).collect()
}

#[cfg(test)]
pub(crate) fn test_proposer_key(id: u16) -> Ed25519KeyPair {
    let i = [1u16, 2, 3, 4, 7, 8, u16::MAX].iter().position(|p| *p == id).unwrap();
    test_key(20 + i as u8)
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
        assert_ne!(m.fingerprint(), test_membership(D, &[1,2,4]).fingerprint());
        let mut entries: Vec<_> = m.members.iter().map(|(id, key)| (*id, *key)).collect();
        entries[0].1 = entries[1].1;
        assert_eq!(Membership::new(D, &entries, &test_proposers()), Err(QuorumReject::InvalidMembership));
        let mut replacement = [0;32];
        replacement.copy_from_slice(test_key(5).public_key().as_ref());
        entries[0].1 = replacement;
        let altered = Membership::new(D, &entries, &test_proposers()).unwrap();
        assert_ne!(m.fingerprint(), altered.fingerprint());
        assert!(!altered.verify_promise(&reply(&m, 2, None)));
    }

    #[test]
    fn signed_prepare_binds_scope_and_proposer_suffix() {
        let m = test_membership(D, &[1,2,3]);
        let request = m.sign_prepare(B, &test_proposer_key(1)).unwrap();
        assert!(m.verify_prepare(&request));
        assert_eq!(m.fingerprint(), [0xcc, 0x83, 0x62, 0x51, 0x67, 0x8b, 0xec, 0xfe, 0x35, 0xbd, 0x6c, 0x06, 0x2e, 0xbb, 0x20, 0xa2, 0x16, 0xd7, 0xe6, 0x6c, 0xc8, 0xf1, 0x07, 0x87, 0x8c, 0x85, 0xbb, 0x90, 0x16, 0xec, 0x32, 0xd4]);
        let vector = m.sign_prepare(65537, &test_proposer_key(1)).unwrap();
        assert_eq!(vector.signature, [0xdd, 0xc9, 0x7f, 0x98, 0x49, 0xc1, 0x04, 0xb2, 0x1e, 0xc6, 0xed, 0xa7, 0x16, 0xa2, 0x66, 0x9c, 0x90, 0x1f, 0x44, 0xa3, 0x0f, 0x9e, 0x2c, 0x41, 0x38, 0x5e, 0x9d, 0x4b, 0x76, 0x0d, 0xac, 0x60, 0x5b, 0x34, 0x5b, 0xf6, 0x9d, 0x57, 0x54, 0x82, 0x12, 0x5e, 0xe5, 0xfb, 0x19, 0x03, 0xab, 0xe1, 0xfd, 0x5b, 0x53, 0xbb, 0xaf, 0x2d, 0x85, 0x4d, 0x8e, 0x4d, 0x7c, 0xbb, 0x50, 0x8e, 0x24, 0x04]);
        assert!(m.sign_prepare(B, &test_proposer_key(2)).is_err());
        assert!(m.sign_prepare(B, &test_key(1)).is_err());
        let mut bad = request;
        bad.ballot += 1;
        assert!(!m.verify_prepare(&bad));
        bad = request;
        bad.domain[0] ^= 1;
        assert!(!m.verify_prepare(&bad));
        bad = request;
        bad.roster[0] ^= 1;
        assert!(!m.verify_prepare(&bad));
        assert!(!test_membership(D, &[1,2,4]).verify_prepare(&request));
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
