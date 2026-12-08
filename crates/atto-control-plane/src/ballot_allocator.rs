//! Fixed-membership proposer ballot allocation. Unique nonzero 16-bit
//! proposer IDs must be assigned by an external authority and never reused
//! within a single-slot acceptor domain. Restoring an old store is NOT safe.
//! Phase 1 may use an allocated ballot. Phase 2 MUST use a successfully bound
//! proposal only. Phase-one responses must carry enrolled Ed25519 signatures.
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, TransactionBehavior, params};
use std::{path::Path, time::Duration};
use crate::durable_acceptor::{create_private_file, private_path};
use crate::phase_one::{Membership, SignedPromise, SignedPrepare};
use ring::signature::Ed25519KeyPair;

/// Smallest ballot with this proposer suffix strictly greater than both inputs.
/// Zero is the unallocated sentinel. A nonzero ballot has a nonzero round.
pub fn next_ballot(last: u64, floor: u64, proposer: u16) -> Option<u64> {
    if proposer == 0 || (last != 0 && (last as u16 != proposer || last >> 16 == 0)) {
        return None;
    }
    let bound = last.max(floor);
    let round = bound >> 16;
    let candidate = (round << 16) | u64::from(proposer);
    if round != 0 && candidate > bound {
        return Some(candidate);
    }
    if round == u64::MAX >> 16 {
        return None;
    }
    Some(((round + 1) << 16) | u64::from(proposer))
}

pub struct BallotAllocator {
    db: Connection,
    proposer: u16,
    domain: [u8; 16],
    roster: [u8; 32],
}

impl BallotAllocator {
    /// Explicit initial enrollment; never reset or recreate an existing store.
    pub fn provision(path: &Path, membership: &Membership, proposer: u16) -> Result<Self> {
        let domain = membership.domain();
        let roster = membership.fingerprint();
        ensure!(membership.contains_proposer(proposer), "invalid proposer enrollment");
        create_private_file(path)?;
        let mut s = Self::connect(path, domain, proposer, roster)?;
        let tx = s.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "CREATE TABLE ballot_allocator (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                domain BLOB NOT NULL CHECK(length(domain)=16 AND domain != zeroblob(16)),
                proposer INTEGER NOT NULL CHECK(proposer BETWEEN 1 AND 65535),
                roster BLOB NOT NULL CHECK(length(roster)=32),
                last BLOB NOT NULL CHECK(length(last)=8),
                bound_value BLOB CHECK(bound_value IS NULL OR (length(bound_value)=32 AND last != zeroblob(8)))
             ) STRICT;",
        )?;
        tx.execute(
            "INSERT INTO ballot_allocator VALUES(1,?1,?2,?3,?4,NULL)",
            params![&domain[..], i64::from(proposer), &roster[..], &[0u8; 8][..]],
        )?;
        tx.commit()?;
        Ok(s)
    }

    pub fn open(path: &Path, membership: &Membership, proposer: u16) -> Result<Self> {
        let domain = membership.domain();
        let roster = membership.fingerprint();
        ensure!(membership.contains_proposer(proposer), "invalid proposer enrollment");
        let s = Self::connect(path, domain, proposer, roster)?;
        Self::read(&s.db, domain, proposer, roster)?;
        Ok(s)
    }

    fn connect(path: &Path, domain: [u8; 16], proposer: u16, roster: [u8; 32]) -> Result<Self> {
        ensure!(domain != [0; 16] && proposer != 0, "invalid proposer enrollment");
        private_path(path, true)?;
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        db.busy_timeout(Duration::from_secs(5))?;
        let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        ensure!(mode.eq_ignore_ascii_case("wal"), "WAL unavailable");
        db.pragma_update(None, "synchronous", "FULL")?;
        let sync: i64 = db.pragma_query_value(None, "synchronous", |r| r.get(0))?;
        ensure!(sync == 2, "FULL synchronous unavailable");
        Ok(Self { db, proposer, domain, roster })
    }

    fn read(db: &Connection, domain: [u8; 16], proposer: u16, roster: [u8; 32]) -> Result<(u64, Option<[u8; 32]>)> {
        let (d, p, stored_roster, b, value): (Vec<u8>, i64, Vec<u8>, Vec<u8>, Option<Vec<u8>>) = db.query_row(
            "SELECT domain, proposer, roster, last, bound_value FROM ballot_allocator WHERE singleton=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )?;
        ensure!(d.as_slice() == &domain[..] && p == i64::from(proposer), "enrollment mismatch");
        ensure!(stored_roster.as_slice() == &roster[..], "membership commitment mismatch");
        let last = u64::from_be_bytes(b.try_into().map_err(|_| anyhow::anyhow!("invalid ballot width"))?);
        ensure!(last == 0 || (last as u16 == proposer && last >> 16 != 0), "invalid stored ballot");
        let value = value.map(|v| v.try_into().map_err(|_| anyhow::anyhow!("invalid proposal width"))).transpose()?;
        ensure!(last != 0 || value.is_none(), "unallocated ballot has a proposal");
        Ok((last, value))
    }

    /// Commit before returning a ballot; ambiguous failures must never return
    /// the candidate. Reopen/retry consumes a newer ballot if commit succeeded.
    pub fn allocate(&mut self, observed_floor: u64) -> Result<u64> {
        let tx = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (last, _) = Self::read(&tx, self.domain, self.proposer, self.roster)?;
        let candidate = next_ballot(last, observed_floor, self.proposer)
            .context("ballot space exhausted")?;
        let n = tx.execute(
            "UPDATE ballot_allocator SET last=?1, bound_value=NULL WHERE singleton=1 AND domain=?2 AND proposer=?3",
            params![&candidate.to_be_bytes()[..], &self.domain[..], i64::from(self.proposer)],
        )?;
        ensure!(n == 1, "enrollment changed or missing");
        tx.commit().context("ballot commit failed; do not use candidate")?;
        Ok(candidate)
    }

    /// Reserve a durable ballot before signing its phase-one request.
    pub fn allocate_prepare(&mut self, membership: &Membership, key: &Ed25519KeyPair, observed_floor: u64) -> Result<SignedPrepare> {
        ensure!(membership.domain() == self.domain && membership.fingerprint() == self.roster, "prepare membership mismatch");
        // Validate key before consuming a ballot.
        ensure!(membership.matches_proposer(self.proposer, key), "proposer key rejected");
        let ballot = self.allocate(observed_floor)?;
        membership.sign_prepare(ballot, key).map_err(|e| anyhow::anyhow!("prepare signing rejected: {e:?}"))
    }

    /// Persist the phase-2 proposal for the currently allocated ballot.
    /// Same-value replay is safe; conflicting and superseded ballots are rejected.
    /// Older bindings may be discarded because their ballots can never be reused.
    /// The caller must first validate a phase-1 quorum and choose its safe value.
    pub fn bind_from_quorum(
        &mut self,
        membership: &Membership,
        ballot: u64,
        fresh: [u8; 32],
        replies: &[SignedPromise],
    ) -> Result<BoundProposal> {
        ensure!(membership.domain() == self.domain, "quorum domain mismatch");
        ensure!(membership.fingerprint() == self.roster, "quorum membership mismatch");
        let value = membership
            .select(ballot, fresh, replies)
            .map_err(|e| anyhow::anyhow!("phase-one rejection: {e:?}"))?;
        self.bind(ballot, value)
    }

    fn bind(&mut self, ballot: u64, value: [u8; 32]) -> Result<BoundProposal> {
        let tx = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (last, bound) = Self::read(&tx, self.domain, self.proposer, self.roster)?;
        ensure!(ballot != 0 && ballot == last, "ballot is not current");
        if let Some(prior) = bound {
            ensure!(prior == value, "conflicting proposal for ballot");
        } else {
            let n = tx.execute(
                "UPDATE ballot_allocator SET bound_value=?1 WHERE singleton=1 AND domain=?2 AND proposer=?3 AND last=?4 AND bound_value IS NULL",
                params![&value[..], &self.domain[..], i64::from(self.proposer), &ballot.to_be_bytes()[..]],
            )?;
            ensure!(n == 1, "proposal binding changed or missing");
        }
        tx.commit().context("proposal commit failed; do not dispatch")?;
        Ok(BoundProposal { domain: self.domain, roster: self.roster, ballot, value })
    }
}

/// Immutable committed proposal; does not confer quorum authorization.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BoundProposal {
    domain: [u8; 16],
    roster: [u8; 32],
    ballot: u64,
    value: [u8; 32],
}

impl BoundProposal {
    pub fn domain(self) -> [u8; 16] { self.domain }
    pub fn roster(self) -> [u8; 32] { self.roster }
    pub fn ballot(self) -> u64 { self.ballot }
    pub fn value(self) -> [u8; 32] { self.value }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roster(domain: [u8; 16]) -> Membership {
        crate::phase_one::test_membership(domain, &[1,2,3])
    }

    #[test]
    fn boundary_and_minimum() {
        assert_eq!(next_ballot(0, 0, 1), Some(65537));
        assert_eq!(next_ballot(0, 65537, 2), Some(65538));
        assert_eq!(next_ballot(65537, 0, 1), Some(131073));
        assert_eq!(next_ballot(1, 0, 1), None);
        assert_eq!(next_ballot(65537, 0, 2), None);
        assert_eq!(next_ballot(0, 0, 0), None);
        assert_eq!(next_ballot(0, u64::MAX - 1, u16::MAX), Some(u64::MAX));
        assert_eq!(next_ballot(u64::MAX, 0, u16::MAX), None);
    }

    #[cfg(unix)]
    #[test]
    fn proposer_paths_fail_closed() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("ballot.sqlite");
        let sidecar = dir.path().join("ballot.sqlite-wal");
        std::fs::write(&sidecar, b"orphan").unwrap();
        assert!(BallotAllocator::provision(&path, &roster([1; 16]), 7).is_err());
        assert!(!path.exists());
        std::fs::remove_file(&sidecar).unwrap();
        drop(BallotAllocator::provision(&path, &roster([1; 16]), 7).unwrap());
        let alias = dir.path().join("alias");
        symlink(&path, &alias).unwrap();
        assert!(BallotAllocator::open(&alias, &roster([1; 16]), 7).is_err());
        std::fs::remove_file(&alias).unwrap();
        std::fs::hard_link(&path, &alias).unwrap();
        assert!(BallotAllocator::open(&path, &roster([1; 16]), 7).is_err());
        std::fs::remove_file(&alias).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(BallotAllocator::open(&path, &roster([1; 16]), 7).is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(BallotAllocator::open(&path, &roster([1; 16]), 7).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn quorum_binding_selects_prior_value_and_rejects_failed_verification() {
        use crate::{phase_one::{Promise, test_key, test_membership}, quorum_acceptor::Accepted};
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700)).unwrap();
        let path = dir.path().join("quorum.sqlite");
        let domain = [1; 16];
        let membership = roster(domain);
        let mut store = BallotAllocator::provision(&path, &membership, 7).unwrap();
        let ballot = store.allocate(65543).unwrap();
        let replies = [
            Promise { domain, member: [1;16], ballot, accepted: Some(Accepted { ballot: 65543, value: [8;32] }) },
            Promise { domain, member: [2;16], ballot, accepted: None },
        ];
        let replies = [membership.sign_committed(replies[0], &test_key(1)).unwrap(), membership.sign_committed(replies[1], &test_key(2)).unwrap()];
        let mut bad = replies;
        bad[1].signature[0] ^= 1;
        assert!(store.bind_from_quorum(&membership, ballot, [9;32], &bad).is_err());
        let committed = store.bind_from_quorum(&membership, ballot, [9;32], &replies).unwrap();
        assert_eq!(committed.value(), [8;32]);
        assert_eq!(committed.roster(), membership.fingerprint());
        let other = test_membership(domain, &[1,2,4]);
        assert!(store.bind_from_quorum(&other, ballot, [9;32], &replies).is_err());
        assert!(BallotAllocator::open(&path, &other, 7).is_err());
        let reordered = test_membership(domain, &[3,1,2]);
        assert!(BallotAllocator::open(&path, &reordered, 7).is_ok());
        assert!(store.bind_from_quorum(&membership, ballot, [9;32], &replies[..1]).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn signed_prepare_uses_durable_current_ballot() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700)).unwrap();
        let path = dir.path().join("signed.sqlite");
        let m = roster([1;16]);
        let mut a = BallotAllocator::provision(&path, &m, 7).unwrap();
        assert!(a.allocate_prepare(&m, &crate::phase_one::test_proposer_key(8), 0).is_err());
        let request = a.allocate_prepare(&m, &crate::phase_one::test_proposer_key(7), 0).unwrap();
        assert_eq!(request.ballot, 65543);
        assert!(m.verify_prepare(&request));
        drop(a);
        let mut a = BallotAllocator::open(&path, &m, 7).unwrap();
        assert!(a.allocate_prepare(&m, &crate::phase_one::test_proposer_key(7), 0).unwrap().ballot > request.ballot);
    }

    #[cfg(unix)]
    #[test]
    fn binding_replay_and_supersession() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700)).unwrap();
        let path = dir.path().join("bound.sqlite");
        let mut a = BallotAllocator::provision(&path, &roster([1; 16]), 7).unwrap();
        assert!(a.bind(0, [1; 32]).is_err());
        let first = a.allocate(0).unwrap();
        let proof = a.bind(first, [1; 32]).unwrap();
        assert_eq!(proof.domain(), [1; 16]);
        assert_eq!(proof.ballot(), first);
        assert_eq!(proof.value(), [1; 32]);
        drop(a);
        let mut b = BallotAllocator::open(&path, &roster([1; 16]), 7).unwrap();
        assert_eq!(b.bind(first, [1; 32]).unwrap(), proof);
        assert!(b.bind(first, [2; 32]).is_err());
        let next = b.allocate(0).unwrap();
        assert!(b.bind(first, [1; 32]).is_err());
        assert!(b.bind(first, [2; 32]).is_err());
        assert!(b.bind(next, [2; 32]).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn independent_connections_bind_once() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700)).unwrap();
        let path = dir.path().join("bound.sqlite");
        let mut a = BallotAllocator::provision(&path, &roster([1; 16]), 7).unwrap();
        let mut b = BallotAllocator::open(&path, &roster([1; 16]), 7).unwrap();
        let ballot = a.allocate(0).unwrap();
        let proof = a.bind(ballot, [1; 32]).unwrap();
        assert!(b.bind(ballot, [2; 32]).is_err());
        assert_eq!(b.bind(ballot, [1; 32]).unwrap(), proof);
        assert!(a.bind(ballot + 65536, [1; 32]).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn reopen_and_independent_connections() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700)).unwrap();
        let path = dir.path().join("ballots.sqlite");
        let mut a = BallotAllocator::provision(&path, &roster([1; 16]), 7).unwrap();
        let mut b = BallotAllocator::open(&path, &roster([1; 16]), 7).unwrap();
        let first = a.allocate(0).unwrap();
        let second = b.allocate(0).unwrap();
        assert!(second > first);
        drop(a);
        drop(b);
        let mut c = BallotAllocator::open(&path, &roster([1; 16]), 7).unwrap();
        assert!(c.allocate(0).unwrap() > second);
        assert!(c.allocate(u64::MAX).is_err());
        assert!(BallotAllocator::open(&path, &roster([2; 16]), 7).is_err());
        assert!(BallotAllocator::open(&path, &roster([1; 16]), 8).is_err());
        assert!(BallotAllocator::provision(&path, &roster([1; 16]), 7).is_err());
    }
}
