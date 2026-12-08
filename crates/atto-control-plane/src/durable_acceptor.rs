//! Source-local SQLite persistence for one acceptor slot.
//! No valid-snapshot rollback or cloned-database resistance is claimed.
//! Only authenticated, globally unique ballots may reach this layer.
use crate::quorum_acceptor::{Accepted, Acceptor, Reject};
use crate::phase_one::{Membership, Promise, SignedPromise, SignedPrepare, SignedAccept, SignedReceipt};
use ring::signature::Ed25519KeyPair;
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
    domain: [u8; 16],
    roster: [u8; 32],
}

impl DurableAcceptor {
    /// Explicit provisioning only. Existing paths are never reinitialized.
    pub fn provision(path: &Path, membership: &Membership, identity: [u8; 16]) -> Result<Self> {
        ensure!(membership.contains(&identity), "acceptor is not enrolled");
        create_private_file(path)?;
        let mut store = Self::connect(path, membership, identity)?;
        let tx = store.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(include_str!("quorum_schema.sql"))?;
        tx.execute(
            "INSERT INTO quorum_acceptor (singleton, identity, domain, roster, promised, accepted_ballot, accepted_value) VALUES (1, ?1, ?2, ?3, ?4, NULL, NULL)",
            params![&identity[..], &store.domain[..], &store.roster[..], &[0u8; 8][..]],
        )?;
        tx.commit()?;
        Ok(store)
    }

    /// Recovery never creates a missing database or inserts an absent row.
    pub fn open(path: &Path, membership: &Membership, identity: [u8; 16]) -> Result<Self> {
        let store = Self::connect(path, membership, identity)?;
        Self::read(&store.db, identity, store.domain, store.roster)?;
        Ok(store)
    }

    fn connect(path: &Path, membership: &Membership, identity: [u8; 16]) -> Result<Self> {
        ensure!(membership.contains(&identity), "acceptor is not enrolled");
        private_path(path, true)?;
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        db.busy_timeout(Duration::from_secs(5))?;
        let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        ensure!(mode.eq_ignore_ascii_case("wal"), "WAL unavailable");
        db.pragma_update(None, "synchronous", "FULL")?;
        let sync: i64 = db.pragma_query_value(None, "synchronous", |r| r.get(0))?;
        ensure!(sync == 2, "FULL synchronous unavailable");
        Ok(Self { db, identity, domain: membership.domain(), roster: membership.fingerprint() })
    }

    fn read(db: &Connection, identity: [u8; 16], domain: [u8; 16], roster: [u8; 32]) -> Result<Acceptor> {
        type Row = (Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>);
        let (id, stored_domain, stored_roster, promise, ballot, value): Row =
            db.query_row(
                "SELECT identity, domain, roster, promised, accepted_ballot, accepted_value FROM quorum_acceptor WHERE singleton=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
            )?;
        ensure!(id.as_slice() == &identity[..], "acceptor identity mismatch");
        ensure!(stored_domain.as_slice() == &domain[..] && stored_roster.as_slice() == &roster[..], "acceptor scope mismatch");
        let promised = u64::from_be_bytes(promise.try_into().map_err(|_| anyhow::anyhow!("invalid promise width"))?);
        let accepted = match (ballot, value) {
            (None, None) => None,
            (Some(b), Some(v)) => Some(Accepted {
                ballot: u64::from_be_bytes(b.try_into().map_err(|_| anyhow::anyhow!("invalid ballot width"))?),
                value: v.try_into().map_err(|_| anyhow::anyhow!("invalid value width"))?,
            }),
            _ => anyhow::bail!("partial accepted value"),
        };
        let valid_ballot = |b: u64| b >> 16 != 0 && b as u16 != 0;
        ensure!(promised == 0 || valid_ballot(promised), "invalid stored promise");
        ensure!(accepted.is_none_or(|a| valid_ballot(a.ballot)), "invalid stored accepted ballot");
        Acceptor::restore(promised, accepted).map_err(|e| anyhow::anyhow!("invalid persisted state: {e:?}"))
    }

    fn check_scope(&self, domain: [u8; 16], roster: [u8; 32], ballot: u64) -> Result<()> {
        ensure!(domain == self.domain && roster == self.roster, "request scope mismatch");
        ensure!(ballot >> 16 != 0 && ballot as u16 != 0, "invalid wire ballot");
        Ok(())
    }

    /// Authenticate the request before mutation; sign only the committed reply.
    pub fn prepare(&mut self, membership: &Membership, signer: &Ed25519KeyPair, request: &SignedPrepare) -> Result<std::result::Result<SignedPromise, Reject>> {
        ensure!(membership.domain() == self.domain && membership.fingerprint() == self.roster, "signing membership mismatch");
        ensure!(membership.matches_signer(&self.identity, signer), "signing key mismatch");
        ensure!(membership.verify_prepare(request), "unauthenticated prepare request");
        match self.prepare_committed(request.domain, request.roster, request.ballot)? {
            Ok(reply) => Ok(Ok(membership.sign_committed(reply, signer).map_err(|e| anyhow::anyhow!("prepare signature rejected: {e:?}"))?)),
            Err(e) => Ok(Err(e)),
        }
    }

    fn prepare_committed(&mut self, domain: [u8; 16], roster: [u8; 32], ballot: u64) -> Result<std::result::Result<Promise, Reject>> {
        self.check_scope(domain, roster, ballot)?;
        let committed = self.apply(|a| a.prepare(ballot))?;
        Ok(committed.map(|a| Promise {
            domain,
            member: self.identity,
            ballot: a.promised(),
            accepted: a.accepted(),
        }))
    }

    /// Authenticate before mutation, and sign only the committed accepted value.
    /// Assumes non-Byzantine enrolled proposers with intact durable bindings.
    pub fn accept(&mut self, membership: &Membership, signer: &Ed25519KeyPair, request: &SignedAccept) -> Result<std::result::Result<SignedReceipt, Reject>> {
        ensure!(membership.domain() == self.domain && membership.fingerprint() == self.roster, "accept membership mismatch");
        ensure!(membership.matches_signer(&self.identity, signer), "signing key mismatch");
        ensure!(membership.verify_accept(request), "unauthenticated accept request");
        match self.accept_committed(request.domain, request.roster, request.ballot, request.value)? {
            Ok(state) => {
                let accepted = state.accepted().context("committed accept missing value")?;
                ensure!(accepted.ballot == request.ballot && accepted.value == request.value, "committed accept mismatch");
                Ok(Ok(membership.sign_receipt(self.identity, accepted, signer)
                    .map_err(|e| anyhow::anyhow!("receipt signature rejected: {e:?}"))?))
            }
            Err(e) => Ok(Err(e)),
        }
    }

    fn accept_committed(&mut self, domain: [u8; 16], roster: [u8; 32], ballot: u64, value: [u8; 32]) -> Result<std::result::Result<Acceptor, Reject>> {
        self.check_scope(domain, roster, ballot)?;
        self.apply(|a| a.accept(ballot, value))
    }

    fn apply(&mut self, f: impl FnOnce(Acceptor) -> std::result::Result<Acceptor, Reject>) -> Result<std::result::Result<Acceptor, Reject>> {
        let tx = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let old = Self::read(&tx, self.identity, self.domain, self.roster)?;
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
            "UPDATE quorum_acceptor SET promised=?1, accepted_ballot=?2, accepted_value=?3 WHERE singleton=1 AND identity=?4 AND domain=?5 AND roster=?6",
            params![&promise[..], ballot.as_ref().map(|b| &b[..]), value.as_ref().map(|v| &v[..]), &self.identity[..], &self.domain[..], &self.roster[..]],
        )?;
        ensure!(n == 1, "acceptor row changed or missing");
        tx.commit().context("durable acceptor commit failed; do not acknowledge")?;
        Ok(Ok(next))
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn membership() -> Membership { crate::phase_one::test_membership([9;16], &[1,2,3]) }
    fn scope() -> [u8; 32] { membership().fingerprint() }

    #[cfg(unix)]
    #[test]
    fn unsafe_paths_fail_closed() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("acceptor.sqlite");
        let orphan = dir.path().join("acceptor.sqlite-wal");
        std::fs::write(&orphan, b"old journal").unwrap();
        assert!(DurableAcceptor::provision(&path, &membership(), [1; 16]).is_err());
        assert!(!path.exists());
        std::fs::remove_file(orphan).unwrap();
        let a = DurableAcceptor::provision(&path, &membership(), [1; 16]).unwrap();
        drop(a);
        let alias = dir.path().join("alias.sqlite");
        symlink(&path, &alias).unwrap();
        assert!(DurableAcceptor::open(&alias, &membership(), [1; 16]).is_err());
        std::fs::remove_file(&alias).unwrap();
        std::fs::hard_link(&path, &alias).unwrap();
        assert!(DurableAcceptor::open(&path, &membership(), [1; 16]).is_err());
        std::fs::remove_file(&alias).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(DurableAcceptor::open(&path, &membership(), [1; 16]).is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let sidecar = dir.path().join("acceptor.sqlite-wal");
        symlink(&alias, &sidecar).unwrap();
        assert!(DurableAcceptor::open(&path, &membership(), [1; 16]).is_err());
        std::fs::remove_file(&sidecar).unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(DurableAcceptor::open(&path, &membership(), [1; 16]).is_err());
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(DurableAcceptor::open(&path, &membership(), [1; 16]).is_ok());
    }

    #[test]
    fn recovery_preserves_full_width_promise_and_value() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700)).unwrap();
        let path = dir.path().join("acceptor.sqlite");
        let mut a = DurableAcceptor::provision(&path, &membership(), [1; 16]).unwrap();
        a.accept_committed([9;16], scope(), u64::MAX, [9; 32]).unwrap().unwrap();
        drop(a);
        let mut b = DurableAcceptor::open(&path, &membership(), [1; 16]).unwrap();
        assert_eq!(b.prepare_committed([9;16], scope(), 65537).unwrap(), Err(Reject::StaleBallot));
        assert_eq!(b.accept_committed([9;16], scope(), u64::MAX, [8; 32]).unwrap(), Err(Reject::ConflictingValue));
        assert_eq!(b.prepare_committed([9;16], scope(), u64::MAX).unwrap().unwrap().accepted.unwrap().value, [9; 32]);
    }

    #[test]
    fn scope_recovery_and_committed_prepare() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700)).unwrap();
        let path = dir.path().join("scope.sqlite");
        let m = membership();
        let wrong = crate::phase_one::test_membership([9;16], &[1,2,4]);
        assert!(DurableAcceptor::provision(&path, &m, [4;16]).is_err());
        let mut a = DurableAcceptor::provision(&path, &m, [1;16]).unwrap();
        assert!(a.prepare_committed([9;16], wrong.fingerprint(), 65537).is_err());
        assert!(a.prepare_committed([8;16], scope(), 65537).is_err());
        assert!(a.prepare_committed([9;16], scope(), 1).is_err());
        let high = m.sign_prepare(131073, &crate::phase_one::test_proposer_key(1)).unwrap();
        assert!(a.prepare(&m, &crate::phase_one::test_key(2), &high).is_err());
        let mut forged = high;
        forged.signature[0] ^= 1;
        assert!(a.prepare(&m, &crate::phase_one::test_key(1), &forged).is_err());
        let request = m.sign_prepare(65537, &crate::phase_one::test_proposer_key(1)).unwrap();
        let signed = a.prepare(&m, &crate::phase_one::test_key(1), &request).unwrap().unwrap();
        assert!(m.verify_promise(&signed));
        let p = signed.promise;
        assert_eq!(p.member, [1;16]);
        assert_eq!(p.ballot, 65537);
        assert_eq!(p.accepted, None);
        a.accept_committed([9;16], scope(), 65537, [7;32]).unwrap().unwrap();
        drop(a);
        assert!(DurableAcceptor::open(&path, &wrong, [1;16]).is_err());
        let mut a = DurableAcceptor::open(&path, &m, [1;16]).unwrap();
        let p = a.prepare_committed([9;16], scope(), 131073).unwrap().unwrap();
        assert_eq!(p.accepted.unwrap().value, [7;32]);
        assert_eq!(p.ballot, 131073);
    }

    #[test]
    fn malformed_persisted_ballot_rejects_recovery() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700)).unwrap();
        let path = dir.path().join("malformed.sqlite");
        drop(DurableAcceptor::provision(&path, &membership(), [1;16]).unwrap());
        let db = Connection::open(&path).unwrap();
        db.execute("UPDATE quorum_acceptor SET promised=?1", params![&1u64.to_be_bytes()[..]]).unwrap();
        drop(db);
        assert!(DurableAcceptor::open(&path, &membership(), [1;16]).is_err());
    }

    #[test]
    fn missing_identity_and_existing_provision_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700)).unwrap();
        let path = dir.path().join("acceptor.sqlite");
        assert!(DurableAcceptor::open(&path, &membership(), [1; 16]).is_err());
        assert!(!path.exists());
        let a = DurableAcceptor::provision(&path, &membership(), [1; 16]).unwrap();
        assert!(DurableAcceptor::provision(&path, &membership(), [1; 16]).is_err());
        assert!(DurableAcceptor::open(&path, &membership(), [2; 16]).is_err());
        drop(a);
        let db = Connection::open(&path).unwrap();
        db.execute("DELETE FROM quorum_acceptor", []).unwrap();
        drop(db);
        assert!(DurableAcceptor::open(&path, &membership(), [1; 16]).is_err());
    }

    #[test]
    fn signed_phase_two_requires_committed_binding_and_valid_keys() {
        use crate::{ballot_allocator::BallotAllocator, phase_one::{test_key, test_proposer_key}};
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700)).unwrap();
        let m = membership();
        let mut proposer = BallotAllocator::provision(&dir.path().join("proposer.sqlite"), &m, 1).unwrap();
        let key = test_proposer_key(1);
        let mut a = DurableAcceptor::provision(&dir.path().join("a.sqlite"), &m, [1;16]).unwrap();
        let mut b = DurableAcceptor::provision(&dir.path().join("b.sqlite"), &m, [2;16]).unwrap();
        let prepare = proposer.allocate_prepare(&m, &key, 0).unwrap();
        let replies = [a.prepare(&m, &test_key(1), &prepare).unwrap().unwrap(),
                       b.prepare(&m, &test_key(2), &prepare).unwrap().unwrap()];
        let bound = proposer.bind_from_quorum(&m, prepare.ballot, [9;32], &replies).unwrap();
        assert!(m.sign_accept(&bound, &test_proposer_key(2)).is_err());
        let request = m.sign_accept(&bound, &key).unwrap();
        let mut bad = request;
        bad.value[0] ^= 1;
        assert!(a.accept(&m, &test_key(1), &bad).is_err());
        assert!(a.accept(&m, &test_key(2), &request).is_err());
        let receipt = a.accept(&m, &test_key(1), &request).unwrap().unwrap();
        assert!(m.verify_receipt(&receipt));
        assert_eq!(receipt.value, [9;32]);
        let second = b.accept(&m, &test_key(2), &request).unwrap().unwrap();
        assert!(m.verify_decision(request.ballot, request.value, &[receipt, second]).is_ok());
        assert!(m.verify_decision(request.ballot, request.value, &[second, receipt]).is_ok());
        assert!(m.verify_decision(request.ballot, request.value, &[receipt]).is_err());
        assert!(m.verify_decision(request.ballot, request.value, &[receipt, receipt]).is_err());
        assert!(m.verify_decision(request.ballot + 65536, request.value, &[receipt, second]).is_err());
        assert!(m.verify_decision(request.ballot, [0;32], &[receipt, second]).is_err());
        let mut forged = second;
        forged.signature[0] ^= 1;
        assert!(m.verify_decision(request.ballot, request.value, &[receipt, forged]).is_err());
        assert_eq!(a.accept(&m, &test_key(1), &request).unwrap().unwrap(), receipt);
        let mut altered = receipt;
        altered.value[0] ^= 1;
        assert!(!m.verify_receipt(&altered));
        drop(a);
        let mut a = DurableAcceptor::open(&dir.path().join("a.sqlite"), &m, [1;16]).unwrap();
        assert_eq!(a.accept(&m, &test_key(1), &request).unwrap().unwrap(), receipt);
        let newer = proposer.allocate_prepare(&m, &key, 0).unwrap();
        a.prepare(&m, &test_key(1), &newer).unwrap().unwrap();
        assert_eq!(a.accept(&m, &test_key(1), &request).unwrap(), Err(Reject::StaleBallot));
    }

    #[test]
    fn independent_connections_cannot_accept_conflicting_same_ballot() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o700)).unwrap();
        let path = dir.path().join("acceptor.sqlite");
        let mut a = DurableAcceptor::provision(&path, &membership(), [1; 16]).unwrap();
        let mut b = DurableAcceptor::open(&path, &membership(), [1; 16]).unwrap();
        a.accept_committed([9;16], scope(), 65540, [1; 32]).unwrap().unwrap();
        assert_eq!(b.accept_committed([9;16], scope(), 65540, [2; 32]).unwrap(), Err(Reject::ConflictingValue));
        assert_eq!(b.accept_committed([9;16], scope(), 65539, [1; 32]).unwrap(), Err(Reject::StaleBallot));
    }
}
