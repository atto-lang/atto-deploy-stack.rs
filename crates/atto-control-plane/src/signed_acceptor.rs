//! Single-slot durable issuance of signed acceptor replies.
//! Requests must already be authorized by the transport boundary. Signing
//! credentials and fixed enrollment are trusted local configuration.
//! No resistance to valid snapshot rollback, cloned stores or key compromise.
use crate::{
    durable_acceptor::private_path,
    quorum_acceptor::{Accepted, Acceptor},
};
use anyhow::{Context, Result, ensure};
use ed25519_dalek::{Signer, SigningKey};
use rusqlite::{Connection, OpenFlags, TransactionBehavior, params};
use signed_quorum_reference::{AcceptVote, PrepareVote, Prior, Roster};
use std::{fs::OpenOptions, path::Path, time::Duration};

pub struct SignedAcceptor {
    db: Connection,
    identity: [u8; 16],
    domain: [u8; 16],
    roster: Roster,
    key: SigningKey,
}

impl SignedAcceptor {
    fn enrollment(
        domain: [u8; 16],
        id: [u8; 16],
        members: &[([u8; 16], [u8; 32])],
        key: &SigningKey,
    ) -> Result<Roster> {
        let roster =
            Roster::new(domain, members).map_err(|e| anyhow::anyhow!("invalid roster: {e:?}"))?;
        ensure!(
            members
                .iter()
                .any(|(i, k)| *i == id && *k == key.verifying_key().to_bytes()),
            "signer enrollment mismatch"
        );
        Ok(roster)
    }

    pub fn provision(
        path: &Path,
        domain: [u8; 16],
        id: [u8; 16],
        members: &[([u8; 16], [u8; 32])],
        key: SigningKey,
    ) -> Result<Self> {
        Self::enrollment(domain, id, members, &key)?;
        private_path(path, false)?;
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        options.open(path)?;
        let mut s = Self::connect(path, domain, id, members, key)?;
        let tx =
            s.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "CREATE TABLE signed_acceptor(
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),
            domain BLOB NOT NULL CHECK(length(domain)=16),
            identity BLOB NOT NULL CHECK(length(identity)=16),
            roster BLOB NOT NULL CHECK(length(roster)=32),
            promised BLOB NOT NULL CHECK(length(promised)=8),
            accepted_ballot BLOB CHECK(accepted_ballot IS NULL OR length(accepted_ballot)=8),
            accepted_value BLOB CHECK(accepted_value IS NULL OR length(accepted_value)=32),
            CHECK((accepted_ballot IS NULL)=(accepted_value IS NULL))
        ) STRICT;",
        )?;
        tx.execute(
            "INSERT INTO signed_acceptor VALUES(1,?1,?2,?3,?4,NULL,NULL)",
            params![&domain[..], &id[..], &s.roster.digest()[..], &[0u8; 8][..]],
        )?;
        tx.commit()?;
        Ok(s)
    }
    pub fn open(
        path: &Path,
        domain: [u8; 16],
        id: [u8; 16],
        members: &[([u8; 16], [u8; 32])],
        key: SigningKey,
    ) -> Result<Self> {
        let s = Self::connect(path, domain, id, members, key)?;
        Self::read(&s.db, s.domain, s.identity, s.roster.digest())?;
        Ok(s)
    }
    fn connect(
        path: &Path,
        domain: [u8; 16],
        id: [u8; 16],
        members: &[([u8; 16], [u8; 32])],
        key: SigningKey,
    ) -> Result<Self> {
        let roster = Self::enrollment(domain, id, members, &key)?;
        private_path(path, true)?;
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        db.busy_timeout(Duration::from_secs(5))?;
        let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        ensure!(mode.eq_ignore_ascii_case("wal"), "WAL unavailable");
        db.pragma_update(None, "synchronous", "FULL")?;
        let sync: i64 = db.pragma_query_value(None, "synchronous", |r| r.get(0))?;
        ensure!(sync == 2, "FULL synchronous unavailable");
        Ok(Self {
            db,
            identity: id,
            domain,
            roster,
            key,
        })
    }
    fn read(db: &Connection, domain: [u8; 16], id: [u8; 16], roster: [u8; 32]) -> Result<Acceptor> {
        type Row = (
            Vec<u8>,
            Vec<u8>,
            Vec<u8>,
            Vec<u8>,
            Option<Vec<u8>>,
            Option<Vec<u8>>,
        );
        let (d,i,r,p,b,v):Row=db.query_row("SELECT domain,identity,roster,promised,accepted_ballot,accepted_value FROM signed_acceptor WHERE singleton=1",[],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?)))?;
        ensure!(
            d.as_slice() == domain && i.as_slice() == id && r.as_slice() == roster,
            "signed enrollment mismatch"
        );
        let promised = u64::from_be_bytes(
            p.try_into()
                .map_err(|_| anyhow::anyhow!("invalid promise width"))?,
        );
        let prior = match (b, v) {
            (None, None) => None,
            (Some(b), Some(v)) => Some(Accepted {
                ballot: u64::from_be_bytes(
                    b.try_into()
                        .map_err(|_| anyhow::anyhow!("invalid ballot width"))?,
                ),
                value: v
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("invalid value width"))?,
            }),
            _ => anyhow::bail!("partial prior"),
        };
        Acceptor::restore(promised, prior)
            .map_err(|e| anyhow::anyhow!("invalid durable state: {e:?}"))
    }
    fn commit(&mut self, ballot: u64, value: Option<[u8; 32]>) -> Result<Acceptor> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let state = Self::read(&tx, self.domain, self.identity, self.roster.digest())?;
        let next = match value {
            None => state.prepare(ballot),
            Some(v) => state.accept(ballot, v),
        }
        .map_err(|e| anyhow::anyhow!("rejected: {e:?}"))?;
        let prior = next.accepted();
        let b = prior.map(|p| p.ballot.to_be_bytes());
        let v = prior.map(|p| p.value);
        let changed=tx.execute("UPDATE signed_acceptor SET promised=?1,accepted_ballot=?2,accepted_value=?3 WHERE singleton=1",
            params![&next.promised().to_be_bytes()[..],b.as_ref().map(|x|&x[..]),v.as_ref().map(|x|&x[..])])?;
        ensure!(changed == 1, "signed acceptor row missing");
        tx.commit().context("acceptor commit failed; do not sign")?;
        Ok(next)
    }
    /// Sign only the committed snapshot. A later promise does not invalidate
    /// the historical reply; ordinary quorum/ballot rules still apply.
    pub fn prepare(&mut self, ballot: u64) -> Result<PrepareVote> {
        let state = self.commit(ballot, None)?;
        let prior = state.accepted().map(|p| Prior {
            ballot: p.ballot,
            value: p.value,
        });
        let signature = self
            .key
            .sign(&self.roster.prepare_message(self.identity, ballot, prior))
            .to_bytes();
        Ok(PrepareVote {
            signer: self.identity,
            ballot,
            prior,
            signature,
        })
    }
    pub fn accept(&mut self, ballot: u64, value: [u8; 32]) -> Result<AcceptVote> {
        self.commit(ballot, Some(value))?;
        let signature = self
            .key
            .sign(&self.roster.accept_message(self.identity, ballot, value))
            .to_bytes();
        Ok(AcceptVote {
            signer: self.identity,
            ballot,
            value,
            signature,
        })
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    #[test]
    fn signed_commit_recovery_and_conflicting_value() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let keys = [1u8, 2, 3].map(|i| SigningKey::from_bytes(&[i; 32]));
        let members: Vec<_> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| ([(i + 1) as u8; 16], k.verifying_key().to_bytes()))
            .collect();
        let roster = Roster::new([9; 16], &members).unwrap();
        let path = dir.path().join("a.db");
        let mut a =
            SignedAcceptor::provision(&path, [9; 16], [1; 16], &members, keys[0].clone()).unwrap();
        let mut b = SignedAcceptor::provision(
            &dir.path().join("b.db"),
            [9; 16],
            [2; 16],
            &members,
            keys[1].clone(),
        )
        .unwrap();
        let ballot = 1u64 << 63;
        let votes = [a.prepare(ballot).unwrap(), b.prepare(ballot).unwrap()];
        let value = roster.select(ballot, &votes, [7; 32]).unwrap();
        a.db.execute_batch("CREATE TRIGGER fail BEFORE UPDATE ON signed_acceptor BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
        assert!(a.accept(ballot, value).is_err());
        assert!(a.prepare(ballot).is_err());
        a.db.execute_batch("DROP TRIGGER fail;").unwrap();
        let av = [
            a.accept(ballot, value).unwrap(),
            b.accept(ballot, value).unwrap(),
        ];
        assert!(roster.certify(ballot, value, &av).is_ok());
        drop(a);
        assert!(SignedAcceptor::open(&path, [8; 16], [1; 16], &members, keys[0].clone()).is_err());
        assert!(SignedAcceptor::open(&path, [9; 16], [1; 16], &members, keys[1].clone()).is_err());
        let mut a =
            SignedAcceptor::open(&path, [9; 16], [1; 16], &members, keys[0].clone()).unwrap();
        assert!(a.accept(ballot, [8; 32]).is_err());
        assert!(a.prepare(ballot - 1).is_err());
        assert!(
            roster
                .certify(ballot, value, &[a.accept(ballot, value).unwrap(), av[1]])
                .is_ok()
        );
        let p = a.prepare(u64::MAX).unwrap();
        assert_eq!(p.prior.unwrap().value, value);
    }
}
