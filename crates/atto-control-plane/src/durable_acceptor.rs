//! Source-local SQLite persistence for one acceptor slot.
//! No valid-snapshot rollback or cloned-database resistance is claimed.
//! Only authenticated, globally unique ballots may reach this layer.
use crate::quorum_acceptor::{Accepted, Acceptor, Reject};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, TransactionBehavior, params};
use std::{fs::OpenOptions, path::Path, time::Duration};

// Requires a trusted owner-only directory. This does not defeat a malicious
// same-UID process or an administrator replacing the directory/ancestor.
#[cfg(unix)]
pub(crate) fn private_path(path: &Path, require_file: bool) -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let parent = path.parent().context("acceptor directory required")?;
    let dir = std::fs::symlink_metadata(parent)?;
    let uid = unsafe { libc::geteuid() };
    ensure!(dir.is_dir() && dir.uid() == uid && dir.mode() & 0o077 == 0,
        "acceptor directory must be owner-only and not a symlink");
    let check = |p: &Path, required: bool| -> Result<()> {
        match std::fs::symlink_metadata(p) {
            Ok(m) => ensure!(m.is_file() && m.uid() == uid && m.nlink() == 1
                && m.mode() & 0o077 == 0, "unsafe acceptor file or sidecar"),
            Err(e) if !required && e.kind() == std::io::ErrorKind::NotFound => {},
            Err(e) => return Err(e.into()),
        }
        Ok(())
    };
    check(path, require_file)?;
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut sidecar = path.as_os_str().to_os_string();
        sidecar.push(suffix);
        let sidecar = Path::new(&sidecar);
        if require_file {
            check(sidecar, false)?;
        } else {
            match std::fs::symlink_metadata(sidecar) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {},
                Err(e) => return Err(e.into()),
                Ok(_) => anyhow::bail!("existing sidecar blocks provisioning"),
            }
        }
    }
    Ok(())
}

#[cfg(not(unix))]
pub(crate) fn private_path(_path: &Path, _require_file: bool) -> Result<()> {
    anyhow::bail!("owner-only acceptor storage policy requires Unix")
}

/// Exclusive initial creation. Reject orphan sidecars instead of reusing them.
pub(crate) fn create_private_file(path: &Path) -> Result<()> {
    private_path(path, false)?;
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    options.open(path)?;
    Ok(())
}

pub struct DurableAcceptor {
    db: Connection,
    identity: [u8; 16],
}

impl DurableAcceptor {
    /// Explicit provisioning only. Existing paths are never reinitialized.
    pub fn provision(path: &Path, identity: [u8; 16]) -> Result<Self> {
        ensure!(identity != [0; 16], "nil acceptor identity");
        create_private_file(path)?;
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
        private_path(path, true)?;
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

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn unsafe_paths_fail_closed() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700)).unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("acceptor.sqlite");
        let orphan = dir.path().join("acceptor.sqlite-wal");
        std::fs::write(&orphan, b"old journal").unwrap();
        assert!(DurableAcceptor::provision(&path, [1; 16]).is_err());
        assert!(!path.exists());
        std::fs::remove_file(orphan).unwrap();
        let a = DurableAcceptor::provision(&path, [1; 16]).unwrap();
        drop(a);
        let alias = dir.path().join("alias.sqlite");
        symlink(&path, &alias).unwrap();
        assert!(DurableAcceptor::open(&alias, [1; 16]).is_err());
        std::fs::remove_file(&alias).unwrap();
        std::fs::hard_link(&path, &alias).unwrap();
        assert!(DurableAcceptor::open(&path, [1; 16]).is_err());
        std::fs::remove_file(&alias).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(DurableAcceptor::open(&path, [1; 16]).is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let sidecar = dir.path().join("acceptor.sqlite-wal");
        symlink(&alias, &sidecar).unwrap();
        assert!(DurableAcceptor::open(&path, [1; 16]).is_err());
        std::fs::remove_file(&sidecar).unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(DurableAcceptor::open(&path, [1; 16]).is_err());
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(DurableAcceptor::open(&path, [1; 16]).is_ok());
    }

    #[test]
    fn recovery_preserves_full_width_promise_and_value() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700)).unwrap();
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
        std::fs::set_permissions(dir.path(), <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700)).unwrap();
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
        std::fs::set_permissions(dir.path(), <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700)).unwrap();
        let path = dir.path().join("acceptor.sqlite");
        let mut a = DurableAcceptor::provision(&path, [1; 16]).unwrap();
        let mut b = DurableAcceptor::open(&path, [1; 16]).unwrap();
        a.accept(4, [1; 32]).unwrap().unwrap();
        assert_eq!(b.accept(4, [2; 32]).unwrap(), Err(Reject::ConflictingValue));
        assert_eq!(b.accept(3, [1; 32]).unwrap(), Err(Reject::StaleBallot));
    }
}
