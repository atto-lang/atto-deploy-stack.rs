//! Independent fixed-roster signed quorum reference. No network service or
//! durable acceptor issuance is implemented. Public fixture keys in tests only.
use ed25519_dalek::{Signature, VerifyingKey};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub type Id = [u8; 16];
pub type Value = [u8; 32];
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Prior {
    pub ballot: u64,
    pub value: Value,
}
#[derive(Clone, Copy, Debug)]
pub struct PrepareVote {
    pub signer: Id,
    pub ballot: u64,
    pub prior: Option<Prior>,
    pub signature: [u8; 64],
}
#[derive(Clone, Copy, Debug)]
pub struct AcceptVote {
    pub signer: Id,
    pub ballot: u64,
    pub value: Value,
    pub signature: [u8; 64],
}
#[derive(Debug, PartialEq, Eq)]
pub enum Reject {
    Roster,
    Scope,
    Count,
    Signer,
    Duplicate,
    Signature,
    Prior,
    Conflict,
}

pub struct Roster {
    domain: Id,
    digest: Value,
    members: BTreeMap<Id, VerifyingKey>,
}
impl Roster {
    /// Configuration must come from trusted enrollment, not a peer message.
    pub fn new(domain: Id, entries: &[(Id, [u8; 32])]) -> Result<Self, Reject> {
        if domain == [0; 16] || !(3..=31).contains(&entries.len()) {
            return Err(Reject::Roster);
        }
        let mut members = BTreeMap::new();
        let mut keys = BTreeSet::new();
        for (id, bytes) in entries {
            let key = VerifyingKey::from_bytes(bytes).map_err(|_| Reject::Roster)?;
            if *id == [0; 16]
                || key.is_weak()
                || !keys.insert(*bytes)
                || members.insert(*id, key).is_some()
            {
                return Err(Reject::Roster);
            }
        }
        let mut hash = Sha256::new();
        hash.update(b"atto-reference-roster-v1");
        hash.update(domain);
        hash.update([members.len() as u8]);
        for (id, key) in &members {
            hash.update(id);
            hash.update(key.as_bytes());
        }
        Ok(Self {
            domain,
            digest: hash.finalize().into(),
            members,
        })
    }
    pub fn digest(&self) -> Value {
        self.digest
    }
    fn prefix(&self, kind: u8, signer: Id, ballot: u64) -> Vec<u8> {
        let mut out = b"atto-reference-vote-v1".to_vec();
        out.push(kind);
        out.extend(self.domain);
        out.extend(self.digest);
        out.extend(signer);
        out.extend(ballot.to_be_bytes());
        out
    }
    /// Sign only after the corresponding acceptor state is durably committed.
    pub fn prepare_message(&self, signer: Id, ballot: u64, prior: Option<Prior>) -> Vec<u8> {
        let mut out = self.prefix(1, signer, ballot);
        match prior {
            None => out.push(0),
            Some(p) => {
                out.push(1);
                out.extend(p.ballot.to_be_bytes());
                out.extend(p.value);
            }
        }
        out
    }
    /// Phase tags separate prepare evidence from actual acceptance.
    pub fn accept_message(&self, signer: Id, ballot: u64, value: Value) -> Vec<u8> {
        let mut out = self.prefix(2, signer, ballot);
        out.extend(value);
        out
    }
    fn count(&self, n: usize, ballot: u64) -> Result<(), Reject> {
        if ballot == 0 {
            return Err(Reject::Scope);
        }
        if n <= self.members.len() / 2 || n > self.members.len() {
            return Err(Reject::Count);
        }
        Ok(())
    }
    fn verify(
        &self,
        seen: &mut BTreeSet<Id>,
        id: Id,
        msg: &[u8],
        sig: &[u8; 64],
    ) -> Result<(), Reject> {
        let key = self.members.get(&id).ok_or(Reject::Signer)?;
        if !seen.insert(id) {
            return Err(Reject::Duplicate);
        }
        key.verify_strict(msg, &Signature::from_bytes(sig))
            .map_err(|_| Reject::Signature)
    }
    pub fn select(
        &self,
        ballot: u64,
        votes: &[PrepareVote],
        fallback: Value,
    ) -> Result<Value, Reject> {
        self.count(votes.len(), ballot)?;
        let mut seen = BTreeSet::new();
        let mut accepted = BTreeMap::new();
        for v in votes {
            if v.ballot != ballot {
                return Err(Reject::Scope);
            }
            self.verify(
                &mut seen,
                v.signer,
                &self.prepare_message(v.signer, v.ballot, v.prior),
                &v.signature,
            )?;
            if let Some(p) = v.prior {
                if p.ballot == 0 || p.ballot > ballot {
                    return Err(Reject::Prior);
                }
                if accepted
                    .insert(p.ballot, p.value)
                    .is_some_and(|old| old != p.value)
                {
                    return Err(Reject::Conflict);
                }
            }
        }
        Ok(accepted.last_key_value().map_or(fallback, |(_, v)| *v))
    }
    pub fn certify(
        &self,
        ballot: u64,
        value: Value,
        votes: &[AcceptVote],
    ) -> Result<Certificate, Reject> {
        self.count(votes.len(), ballot)?;
        let mut seen = BTreeSet::new();
        for v in votes {
            if v.ballot != ballot || v.value != value {
                return Err(Reject::Scope);
            }
            self.verify(
                &mut seen,
                v.signer,
                &self.accept_message(v.signer, v.ballot, v.value),
                &v.signature,
            )?;
        }
        Ok(Certificate {
            domain: self.domain,
            roster: self.digest,
            ballot,
            value,
        })
    }
}
/// Historical agreement evidence, not a current leadership lease or mutation permission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Certificate {
    domain: Id,
    roster: Value,
    ballot: u64,
    value: Value,
}
impl Certificate {
    pub fn domain(&self) -> Id {
        self.domain
    }
    pub fn roster(&self) -> Value {
        self.roster
    }
    pub fn ballot(&self) -> u64 {
        self.ballot
    }
    pub fn value(&self) -> Value {
        self.value
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};
    fn fixture(n: u8, scope: u8) -> (Roster, Vec<SigningKey>) {
        let keys: Vec<_> = (1..=n).map(|i| SigningKey::from_bytes(&[i; 32])).collect();
        let entries: Vec<_> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| ([(i + 1) as u8; 16], k.verifying_key().to_bytes()))
            .collect();
        (Roster::new([scope; 16], &entries).unwrap(), keys)
    }
    fn prepare(r: &Roster, k: &[SigningKey], i: usize, b: u64, p: Option<Prior>) -> PrepareVote {
        let signer = [(i + 1) as u8; 16];
        PrepareVote {
            signer,
            ballot: b,
            prior: p,
            signature: k[i].sign(&r.prepare_message(signer, b, p)).to_bytes(),
        }
    }
    fn accept(r: &Roster, k: &[SigningKey], i: usize, b: u64, v: Value) -> AcceptVote {
        let signer = [(i + 1) as u8; 16];
        AcceptVote {
            signer,
            ballot: b,
            value: v,
            signature: k[i].sign(&r.accept_message(signer, b, v)).to_bytes(),
        }
    }
    #[test]
    fn majority_subsets_and_unsigned_boundaries() {
        let mut checked = 0;
        for n in [3, 4, 5] {
            let (r, k) = fixture(n, 9);
            for b in [1, 65537, (1u64 << 53) + 1, 1u64 << 63, u64::MAX] {
                let av: Vec<_> = (0..n as usize)
                    .map(|i| accept(&r, &k, i, b, [7; 32]))
                    .collect();
                let pv: Vec<_> = (0..n as usize)
                    .map(|i| prepare(&r, &k, i, b, None))
                    .collect();
                for mask in 0..1usize << n {
                    let votes: Vec<_> = av
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| mask & (1 << i) != 0)
                        .map(|(_, v)| *v)
                        .collect();
                    let prepares: Vec<_> = pv
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| mask & (1 << i) != 0)
                        .map(|(_, v)| *v)
                        .collect();
                    let valid = votes.len() > n as usize / 2;
                    assert_eq!(r.certify(b, [7; 32], &votes).is_ok(), valid);
                    assert_eq!(
                        r.select(b, &prepares, [8; 32]).ok(),
                        valid.then_some([8; 32])
                    );
                    checked += 2;
                }
            }
        }
        println!("majority decisions checked: {checked}");
    }
    #[test]
    fn signatures_bind_every_field_and_phase() {
        let (r, k) = fixture(3, 9);
        let (other, _) = fixture(3, 8);
        let (expanded, _) = fixture(4, 9);
        let b = u64::MAX;
        let value = [5; 32];
        let a = accept(&r, &k, 0, b, value);
        let c = accept(&r, &k, 1, b, value);
        assert_eq!(r.certify(b, value, &[a, c]).unwrap().value(), value);
        assert!(r.certify(b, value, &[a, a]).is_err());
        assert!(other.certify(b, value, &[a, c]).is_err());
        let e = accept(&expanded, &k, 2, b, value);
        assert!(expanded.certify(b, value, &[a, c, e]).is_err());
        let mut changed = c;
        changed.signer = [3; 16];
        assert!(r.certify(b, value, &[a, changed]).is_err());
        changed = c;
        changed.signer = [4; 16];
        assert!(r.certify(b, value, &[a, changed]).is_err());
        changed = c;
        changed.ballot = b - 1;
        assert!(r.certify(b, value, &[a, changed]).is_err());
        changed = c;
        changed.value = [6; 32];
        assert!(r.certify(b, value, &[a, changed]).is_err());
        for bit in 0..512 {
            changed = c;
            changed.signature[bit / 8] ^= 1 << (bit % 8);
            assert_eq!(r.certify(b, value, &[a, changed]), Err(Reject::Signature));
        }
        let p = prepare(&r, &k, 1, b, None);
        changed = c;
        changed.signature = p.signature;
        assert_eq!(r.certify(b, value, &[a, changed]), Err(Reject::Signature));
        let mut p = prepare(
            &r,
            &k,
            1,
            b,
            Some(Prior {
                ballot: 1,
                value: [1; 32],
            }),
        );
        let q = prepare(&r, &k, 0, b, None);
        p.prior = Some(Prior {
            ballot: 2,
            value: [1; 32],
        });
        assert_eq!(r.select(b, &[q, p], [9; 32]), Err(Reject::Signature));
        println!(
            "signature mutation controls: 512 individual bit flips plus field/scope/phase controls"
        );
    }
    #[test]
    fn highest_prior_and_roster_validation() {
        let (r, k) = fixture(3, 9);
        let a = prepare(
            &r,
            &k,
            0,
            u64::MAX,
            Some(Prior {
                ballot: 1,
                value: [1; 32],
            }),
        );
        let b = prepare(
            &r,
            &k,
            1,
            u64::MAX,
            Some(Prior {
                ballot: 1u64 << 63,
                value: [2; 32],
            }),
        );
        assert_eq!(r.select(u64::MAX, &[a, b], [3; 32]), Ok([2; 32]));
        let c = prepare(
            &r,
            &k,
            2,
            u64::MAX,
            Some(Prior {
                ballot: 1,
                value: [4; 32],
            }),
        );
        assert_eq!(
            r.select(u64::MAX, &[a, b, c], [3; 32]),
            Err(Reject::Conflict)
        );
        let bad = prepare(
            &r,
            &k,
            1,
            2,
            Some(Prior {
                ballot: 3,
                value: [2; 32],
            }),
        );
        let good = prepare(&r, &k, 0, 2, None);
        assert_eq!(r.select(2, &[good, bad], [3; 32]), Err(Reject::Prior));
        let entries: Vec<_> = k
            .iter()
            .enumerate()
            .map(|(i, k)| ([(i + 1) as u8; 16], k.verifying_key().to_bytes()))
            .collect();
        let mut reversed = entries.clone();
        reversed.reverse();
        assert_eq!(
            Roster::new([9; 16], &reversed).unwrap().digest(),
            r.digest()
        );
        let mut duplicate = entries.clone();
        duplicate[1].1 = duplicate[0].1;
        assert!(Roster::new([9; 16], &duplicate).is_err());
        duplicate = entries.clone();
        duplicate[1].0 = duplicate[0].0;
        assert!(Roster::new([9; 16], &duplicate).is_err());
        assert!(Roster::new([0; 16], &entries).is_err());
    }
}

pub mod decision_journal;
