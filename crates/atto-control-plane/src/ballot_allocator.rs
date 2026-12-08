//! Fixed-membership proposer ballot allocation. Unique nonzero 16-bit
//! proposer IDs must be assigned by an external authority and never reused
//! within an acceptor domain. Restoring an old store is NOT safe.
use anyhow::{Context, Result, ensure};
use crate::durable_acceptor::private_path;
use rusqlite::{Connection, OpenFlags, TransactionBehavior, params};
use std::{fs::OpenOptions, path::Path, time::Duration};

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
}

impl BallotAllocator {
    /// Explicit initial enrollment; never reset or recreate an existing store.
    pub fn provision(path: &Path, domain: [u8; 16], proposer: u16) -> Result<Self> {
        ensure!(domain != [0; 16] && proposer != 0, "invalid proposer enrollment");
        private_path(path, false)?;
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        options.open(path)?;
        let mut s = Self::connect(path, domain, proposer)?;
        let tx = s.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "CREATE TABLE ballot_allocator (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                domain BLOB NOT NULL CHECK(length(domain)=16 AND domain != zeroblob(16)),
                proposer INTEGER NOT NULL CHECK(proposer BETWEEN 1 AND 65535),
                last BLOB NOT NULL CHECK(length(last)=8)
             ) STRICT;",
        )?;
        tx.execute(
            "INSERT INTO ballot_allocator VALUES(1,?1,?2,?3)",
            params![&domain[..], i64::from(proposer), &[0u8; 8][..]],
        )?;
        tx.commit()?;
        Ok(s)
    }

    pub fn open(path: &Path, domain: [u8; 16], proposer: u16) -> Result<Self> {
        let s = Self::connect(path, domain, proposer)?;
        Self::read(&s.db, domain, proposer)?;
        Ok(s)
    }

    fn connect(path: &Path, domain: [u8; 16], proposer: u16) -> Result<Self> {
        ensure!(domain != [0; 16] && proposer != 0, "invalid proposer enrollment");
        private_path(path, true)?;
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        db.busy_timeout(Duration::from_secs(5))?;
        let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        ensure!(mode.eq_ignore_ascii_case("wal"), "WAL unavailable");
        db.pragma_update(None, "synchronous", "FULL")?;
        let sync: i64 = db.pragma_query_value(None, "synchronous", |r| r.get(0))?;
        ensure!(sync == 2, "FULL synchronous unavailable");
        Ok(Self { db, proposer, domain })
    }

    fn read(db: &Connection, domain: [u8; 16], proposer: u16) -> Result<u64> {
        let (d, p, b): (Vec<u8>, i64, Vec<u8>) = db.query_row(
            "SELECT domain, proposer, last FROM ballot_allocator WHERE singleton=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        ensure!(d.as_slice() == &domain[..] && p == i64::from(proposer), "enrollment mismatch");
        let last = u64::from_be_bytes(b.try_into().map_err(|_| anyhow::anyhow!("invalid ballot width"))?);
        ensure!(last == 0 || (last as u16 == proposer && last >> 16 != 0), "invalid stored ballot");
        Ok(last)
    }

    /// Commit before returning a ballot; ambiguous failures must never return
    /// the candidate. Reopen/retry consumes a newer ballot if commit succeeded.
    pub fn allocate(&mut self, observed_floor: u64) -> Result<u64> {
        let tx = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let last = Self::read(&tx, self.domain, self.proposer)?;
        let candidate = next_ballot(last, observed_floor, self.proposer)
            .context("ballot space exhausted")?;
        let n = tx.execute(
            "UPDATE ballot_allocator SET last=?1 WHERE singleton=1 AND domain=?2 AND proposer=?3",
            params![&candidate.to_be_bytes()[..], &self.domain[..], i64::from(self.proposer)],
        )?;
        ensure!(n == 1, "enrollment changed or missing");
        tx.commit().context("ballot commit failed; do not use candidate")?;
        Ok(candidate)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn allocator_rejects_unsafe_recovery_paths() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("ballots.sqlite");
        let alias = dir.path().join("alias.sqlite");
        assert!(BallotAllocator::open(&path, [1;16], 7).is_err());
        let mut a = BallotAllocator::provision(&path, [1;16], 7).unwrap();
        let first = a.allocate(0).unwrap();
        drop(a);
        symlink(&path, &alias).unwrap();
        assert!(BallotAllocator::open(&alias, [1;16], 7).is_err());
        std::fs::remove_file(&alias).unwrap();
        std::fs::hard_link(&path, &alias).unwrap();
        assert!(BallotAllocator::open(&path, [1;16], 7).is_err());
        std::fs::remove_file(&alias).unwrap();
        let sidecar = dir.path().join("ballots.sqlite-wal");
        symlink(&alias, &sidecar).unwrap();
        assert!(BallotAllocator::open(&path, [1;16], 7).is_err());
        std::fs::remove_file(sidecar).unwrap();
        let mut a = BallotAllocator::open(&path, [1;16], 7).unwrap();
        assert!(a.allocate(0).unwrap() > first);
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

    #[test]
    fn reopen_and_independent_connections() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ballots.sqlite");
        let mut a = BallotAllocator::provision(&path, [1; 16], 7).unwrap();
        let mut b = BallotAllocator::open(&path, [1; 16], 7).unwrap();
        let first = a.allocate(0).unwrap();
        let second = b.allocate(0).unwrap();
        assert!(second > first);
        drop(a);
        drop(b);
        let mut c = BallotAllocator::open(&path, [1; 16], 7).unwrap();
        assert!(c.allocate(0).unwrap() > second);
        assert!(c.allocate(u64::MAX).is_err());
        assert!(BallotAllocator::open(&path, [2; 16], 7).is_err());
        assert!(BallotAllocator::open(&path, [1; 16], 8).is_err());
        assert!(BallotAllocator::provision(&path, [1; 16], 7).is_err());
    }
}
