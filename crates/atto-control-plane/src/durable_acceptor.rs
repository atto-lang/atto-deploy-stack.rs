//! Source-local SQLite persistence for one acceptor slot.
//! No valid-snapshot rollback or cloned-database resistance is claimed.
//! Only authenticated, globally unique ballots may reach this layer.
use crate::quorum_acceptor::{Accepted, Acceptor, Reject};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, TransactionBehavior, params};
use std::{fs::OpenOptions, path::Path, time::Duration};

pub struct DurableAcceptor {
    db: Connection,
    identity: [u8; 16],
}

impl DurableAcceptor {
    /// Explicit provisioning only. Existing paths are never reinitialized.
    pub fn provision(path: &Path, identity: [u8; 16]) -> Result<Self> {
        ensure!(identity != [0; 16], "nil acceptor identity");
        OpenOptions::new().write(true).create_new(true).open(path)?;
        let mut store = Self::connect(path, identity)?;
        let tx = store.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(include_str!("quorum_schema.sql"))?;
        tx.execute(
            "INSERT INTO quorum_acceptor VALUES (1, ?1, ?2, NULL, NULL)",
            params![&identity[..], &[0u8; 8][..]],
        )?;
        tx.commit()?;
        Ok(store)
    }

    /// Recovery never creates a missing database or inserts an absent row.
    pub fn open(path: &Path, identity: [u8; 16]) -> Result<Self> {
        let store = Self::connect(path, identity)?;
        Self::read(&store.db, identity)?;
        Ok(store)
    }

    fn connect(path: &Path, identity: [u8; 16]) -> Result<Self> {
        ensure!(identity != [0; 16], "nil acceptor identity");
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        db.busy_timeout(Duration::from_secs(5))?;
        let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        ensure!(mode.eq_ignore_ascii_case("wal"), "WAL unavailable");
        db.pragma_update(None, "synchronous", "FULL")?;
        let sync: i64 = db.pragma_query_value(None, "synchronous", |r| r.get(0))?;
        ensure!(sync == 2, "FULL synchronous unavailable");
        Ok(Self { db, identity })
    }

    fn read(db: &Connection, identity: [u8; 16]) -> Result<Acceptor> {
        let (id, promise, ballot, value): (Vec<u8>, Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>) =
            db.query_row(
                "SELECT identity, promised, accepted_ballot, accepted_value FROM quorum_acceptor WHERE singleton=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?;
        ensure!(id.as_slice() == &identity[..], "acceptor identity mismatch");
        let promised = u64::from_be_bytes(promise.try_into().map_err(|_| anyhow::anyhow!("invalid promise width"))?);
        let accepted = match (ballot, value) {
            (None, None) => None,
            (Some(b), Some(v)) => Some(Accepted {
                ballot: u64::from_be_bytes(b.try_into().map_err(|_| anyhow::anyhow!("invalid ballot width"))?),
                value: v.try_into().map_err(|_| anyhow::anyhow!("invalid value width"))?,
            }),
            _ => anyhow::bail!("partial accepted value"),
        };
        Acceptor::restore(promised, accepted).map_err(|e| anyhow::anyhow!("invalid persisted state: {e:?}"))
    }

    pub fn prepare(&mut self, ballot: u64) -> Result<std::result::Result<Acceptor, Reject>> {
        self.apply(|a| a.prepare(ballot))
    }

    pub fn accept(&mut self, ballot: u64, value: [u8; 32]) -> Result<std::result::Result<Acceptor, Reject>> {
        self.apply(|a| a.accept(ballot, value))
    }

    fn apply(&mut self, f: impl FnOnce(Acceptor) -> std::result::Result<Acceptor, Reject>) -> Result<std::result::Result<Acceptor, Reject>> {
        let tx = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let old = Self::read(&tx, self.identity)?;
        let next = match f(old) {
            Ok(next) => next,
            Err(e) => {
                tx.rollback()?;
                return Ok(Err(e));
            }
        };
        let promise = next.promised().to_be_bytes();
        let accepted = next.accepted();
        let ballot = accepted.map(|a| a.ballot.to_be_bytes());
        let value = accepted.map(|a| a.value);
        let n = tx.execute(
            "UPDATE quorum_acceptor SET promised=?1, accepted_ballot=?2, accepted_value=?3 WHERE singleton=1 AND identity=?4",
            params![&promise[..], ballot.as_ref().map(|b| &b[..]), value.as_ref().map(|v| &v[..]), &self.identity[..]],
        )?;
        ensure!(n == 1, "acceptor row changed or missing");
        tx.commit().context("durable acceptor commit failed; do not acknowledge")?;
        Ok(Ok(next))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_preserves_full_width_promise_and_value() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("acceptor.sqlite");
        let mut a = DurableAcceptor::provision(&path, [1; 16]).unwrap();
        a.accept(u64::MAX, [9; 32]).unwrap().unwrap();
        drop(a);
        let mut b = DurableAcceptor::open(&path, [1; 16]).unwrap();
        assert_eq!(b.prepare(1).unwrap(), Err(Reject::StaleBallot));
        assert_eq!(b.accept(u64::MAX, [8; 32]).unwrap(), Err(Reject::ConflictingValue));
        assert_eq!(b.prepare(u64::MAX).unwrap().unwrap().accepted().unwrap().value, [9; 32]);
    }

    #[test]
    fn missing_identity_and_existing_provision_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("acceptor.sqlite");
        assert!(DurableAcceptor::open(&path, [1; 16]).is_err());
        assert!(!path.exists());
        let a = DurableAcceptor::provision(&path, [1; 16]).unwrap();
        assert!(DurableAcceptor::provision(&path, [1; 16]).is_err());
        assert!(DurableAcceptor::open(&path, [2; 16]).is_err());
        drop(a);
        let db = Connection::open(&path).unwrap();
        db.execute("DELETE FROM quorum_acceptor", []).unwrap();
        drop(db);
        assert!(DurableAcceptor::open(&path, [1; 16]).is_err());
    }

    #[test]
    fn independent_connections_cannot_accept_conflicting_same_ballot() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("acceptor.sqlite");
        let mut a = DurableAcceptor::provision(&path, [1; 16]).unwrap();
        let mut b = DurableAcceptor::open(&path, [1; 16]).unwrap();
        a.accept(4, [1; 32]).unwrap().unwrap();
        assert_eq!(b.accept(4, [2; 32]).unwrap(), Err(Reject::ConflictingValue));
        assert_eq!(b.accept(3, [1; 32]).unwrap(), Err(Reject::StaleBallot));
    }
}
