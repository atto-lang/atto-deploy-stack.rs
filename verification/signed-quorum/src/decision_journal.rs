//! Standalone logical single-slot decision journal. Trusted local directory,
//! fixed enrollment and intact storage assumed; not a leadership lease.
use super::{AcceptVote, Certificate, Roster, Value};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};
use std::{fs::OpenOptions, path::Path, time::Duration};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
#[derive(Debug, PartialEq, Eq)]
pub enum Publication {
    New(Certificate),
    Replay(Certificate),
    Conflict,
}
pub struct Journal {
    db: Connection,
    roster: Roster,
}

fn encode(votes: &[AcceptVote]) -> Vec<u8> {
    let mut ordered = votes.to_vec();
    ordered.sort_by_key(|v| v.signer);
    let mut bytes = Vec::with_capacity(1 + 80 * ordered.len());
    bytes.push(ordered.len() as u8);
    for v in ordered {
        bytes.extend(v.signer);
        bytes.extend(v.signature);
    }
    bytes
}
fn decode(bytes: &[u8], ballot: u64, value: Value) -> Result<Vec<AcceptVote>> {
    if bytes.is_empty()
        || !(2..=31).contains(&bytes[0])
        || bytes.len() != 1 + 80 * usize::from(bytes[0])
    {
        return Err("invalid certificate length".into());
    }
    let mut votes = Vec::new();
    for row in bytes[1..].as_chunks::<80>().0 {
        let signer = row[..16].try_into()?;
        if votes
            .last()
            .is_some_and(|v: &AcceptVote| v.signer >= signer)
        {
            return Err("noncanonical signer order".into());
        }
        votes.push(AcceptVote {
            signer,
            ballot,
            value,
            signature: row[16..].try_into()?,
        });
    }
    Ok(votes)
}
fn fingerprint(roster: &Roster, ballot: u64, value: Value, bytes: &[u8]) -> Value {
    let mut h = Sha256::new();
    h.update(b"decision-journal-v1");
    h.update(roster.domain);
    h.update(roster.digest());
    h.update(ballot.to_be_bytes());
    h.update(value);
    h.update(bytes);
    h.finalize().into()
}
impl Journal {
    pub fn provision(path: &Path, roster: Roster) -> Result<Self> {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options.open(path)?;
        let mut j = Self::connect(path, roster)?;
        let tx =
            j.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch("CREATE TABLE enrollment(slot INTEGER PRIMARY KEY CHECK(slot=1),domain BLOB NOT NULL CHECK(length(domain)=16),roster BLOB NOT NULL CHECK(length(roster)=32), publication BLOB CHECK(publication IS NULL OR length(publication)=32)) STRICT;
          CREATE TABLE decision(slot INTEGER PRIMARY KEY CHECK(slot=1),ballot BLOB NOT NULL CHECK(length(ballot)=8),value BLOB NOT NULL CHECK(length(value)=32),votes BLOB NOT NULL CHECK(length(votes) BETWEEN 161 AND 2481)) STRICT;
          CREATE TABLE audit(slot INTEGER PRIMARY KEY CHECK(slot=1),digest BLOB NOT NULL CHECK(length(digest)=32)) STRICT;")?;
        tx.execute(
            "INSERT INTO enrollment VALUES(1,?1,?2,NULL)",
            params![&j.roster.domain[..], &j.roster.digest()[..]],
        )?;
        tx.commit()?;
        Ok(j)
    }
    fn connect(path: &Path, roster: Roster) -> Result<Self> {
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        db.busy_timeout(Duration::from_secs(5))?;
        let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err("WAL unavailable".into());
        }
        db.pragma_update(None, "synchronous", "FULL")?;
        let sync: i64 = db.pragma_query_value(None, "synchronous", |r| r.get(0))?;
        if sync != 2 {
            return Err("FULL synchronous unavailable".into());
        }
        Ok(Self { db, roster })
    }
    pub fn open(path: &Path, roster: Roster) -> Result<Self> {
        let mut j = Self::connect(path, roster)?;
        j.recover()?;
        Ok(j)
    }
    fn read(db: &Connection, roster: &Roster) -> Result<Option<Certificate>> {
        let (domain,digest,marker):(Vec<u8>,Vec<u8>,Option<Vec<u8>>)=db.query_row(
            "SELECT CASE WHEN typeof(domain)='blob' AND length(domain)=16 THEN domain ELSE NULL END,
                    CASE WHEN typeof(roster)='blob' AND length(roster)=32 THEN roster ELSE NULL END,
                    CASE WHEN publication IS NULL THEN NULL WHEN typeof(publication)='blob' AND length(publication)=32 THEN publication ELSE x'00' END
             FROM enrollment WHERE slot=1",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        if marker.as_ref().is_some_and(|m| m.len() != 32) {
            return Err("invalid publication marker".into());
        }
        if domain.as_slice() != roster.domain || digest.as_slice() != roster.digest() {
            return Err("enrollment mismatch".into());
        }
        type Row = (Vec<u8>, Vec<u8>, Vec<u8>);
        let row:Option<Row>=db.query_row("SELECT CASE WHEN typeof(ballot)='blob' AND length(ballot)=8 THEN ballot ELSE NULL END,
                    CASE WHEN typeof(value)='blob' AND length(value)=32 THEN value ELSE NULL END,
                    CASE WHEN typeof(votes)='blob' AND length(votes) BETWEEN 161 AND 2481 THEN votes ELSE NULL END
             FROM decision WHERE slot=1",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let audit:Option<Vec<u8>>=db.query_row("SELECT CASE WHEN typeof(digest)='blob' AND length(digest)=32 THEN digest ELSE NULL END FROM audit WHERE slot=1",[],|r|r.get(0)).optional()?;
        match (row, audit, marker) {
            (None, None, None) => Ok(None),
            (Some((b, v, bytes)), Some(a), Some(m)) => {
                let ballot = u64::from_be_bytes(b.as_slice().try_into()?);
                let value: Value = v.as_slice().try_into()?;
                let votes = decode(&bytes, ballot, value)?;
                let cert = roster
                    .certify(ballot, value, &votes)
                    .map_err(|e| format!("invalid persisted certificate: {e:?}"))?;
                let expected = fingerprint(roster, ballot, value, &bytes);
                if a.as_slice() != expected || m.as_slice() != expected {
                    return Err("publication digest mismatch".into());
                }
                Ok(Some(cert))
            }
            _ => Err("incomplete publication".into()),
        }
    }
    pub fn recover(&mut self) -> Result<Option<Certificate>> {
        // All reads share one snapshot, even with a concurrent publication.
        let tx = self.db.transaction()?;
        let result = Self::read(&tx, &self.roster)?;
        tx.commit()?;
        Ok(result)
    }
    pub fn publish(
        &mut self,
        ballot: u64,
        value: Value,
        votes: &[AcceptVote],
    ) -> Result<Publication> {
        let cert = self
            .roster
            .certify(ballot, value, votes)
            .map_err(|e| format!("invalid quorum: {e:?}"))?;
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(previous) = Self::read(&tx, &self.roster)? {
            let out = if previous.value() == value {
                Publication::Replay(previous)
            } else {
                Publication::Conflict
            };
            tx.commit()?;
            return Ok(out);
        }
        let encoded = encode(votes);
        let audit = fingerprint(&self.roster, ballot, value, &encoded);
        tx.execute(
            "INSERT INTO decision VALUES(1,?1,?2,?3)",
            params![&ballot.to_be_bytes()[..], &value[..], encoded],
        )?;
        tx.execute("INSERT INTO audit VALUES(1,?1)", params![&audit[..]])?;
        let changed = tx.execute(
            "UPDATE enrollment SET publication=?1 WHERE slot=1 AND publication IS NULL",
            params![&audit[..]],
        )?;
        if changed != 1 {
            return Err("publication marker changed or missing".into());
        }
        tx.commit()?;
        Ok(Publication::New(cert))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};
    fn roster(scope: u8) -> (Roster, [SigningKey; 3]) {
        let k = [1u8, 2, 3].map(|i| SigningKey::from_bytes(&[i; 32]));
        let entries: Vec<_> = k
            .iter()
            .enumerate()
            .map(|(i, k)| ([(i + 1) as u8; 16], k.verifying_key().to_bytes()))
            .collect();
        (Roster::new([scope; 16], &entries).unwrap(), k)
    }
    fn votes(b: u64, v: Value) -> [AcceptVote; 2] {
        let (r, k) = roster(9);
        std::array::from_fn(|i| {
            let signer = [(i + 1) as u8; 16];
            AcceptVote {
                signer,
                ballot: b,
                value: v,
                signature: k[i].sign(&r.accept_message(signer, b, v)).to_bytes(),
            }
        })
    }
    #[test]
    fn recovery_rollback_and_corruption() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("j.db");
        assert!(Journal::open(&p, roster(9).0).is_err());
        assert!(!p.exists());
        let mut j = Journal::provision(&p, roster(9).0).unwrap();
        let b = u64::MAX;
        let v = [7; 32];
        let av = votes(b, v);
        assert!(j.recover().unwrap().is_none());
        j.db.execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON audit BEGIN SELECT RAISE(ABORT,'fixture'); END;",
        )
        .unwrap();
        assert!(j.publish(b, v, &av).is_err());
        assert!(j.recover().unwrap().is_none());
        j.db.execute_batch("DROP TRIGGER fail;").unwrap();
        let Publication::New(c) = j.publish(b, v, &av).unwrap() else {
            panic!("new")
        };
        assert_eq!(
            j.publish(b, v, &[av[1], av[0]]).unwrap(),
            Publication::Replay(c)
        );
        assert_eq!(
            j.publish(1, v, &votes(1, v)).unwrap(),
            Publication::Replay(c)
        );
        assert_eq!(
            j.publish(1, [8; 32], &votes(1, [8; 32])).unwrap(),
            Publication::Conflict
        );
        let mut bad = av;
        bad[0].signature[0] ^= 1;
        assert!(j.publish(b, v, &bad).is_err());
        drop(j);
        assert!(Journal::open(&p, roster(8).0).is_err());
        let mut j = Journal::open(&p, roster(9).0).unwrap();
        assert_eq!(j.recover().unwrap(), Some(c));
        let mut bytes = encode(&av);
        bytes[17] ^= 1;
        j.db.execute("UPDATE decision SET votes=?1", [bytes])
            .unwrap();
        assert!(j.recover().is_err());
    }
    #[test]
    fn partial_record_loss_and_bounded_recovery() {
        // A remaining marker distinguishes missing decision+audit from an empty store.
        // A full rollback or coordinated alteration of all three records is out of scope.
        for mask in 1..7 {
            let d = tempfile::tempdir().unwrap();
            let p = d.path().join("j.db");
            let mut j = Journal::provision(&p, roster(9).0).unwrap();
            let v = [7; 32];
            let av = votes(u64::MAX, v);
            assert!(matches!(
                j.publish(u64::MAX, v, &av).unwrap(),
                Publication::New(_)
            ));
            if mask & 1 != 0 {
                j.db.execute("DELETE FROM decision", []).unwrap();
            }
            if mask & 2 != 0 {
                j.db.execute("DELETE FROM audit", []).unwrap();
            }
            if mask & 4 != 0 {
                j.db.execute("UPDATE enrollment SET publication=NULL", [])
                    .unwrap();
            }
            assert!(j.recover().is_err());
            assert!(j.publish(1, [8; 32], &votes(1, [8; 32])).is_err());
            drop(j);
            assert!(Journal::open(&p, roster(9).0).is_err());
        }
        for (table, column) in [
            ("decision", "votes"),
            ("decision", "ballot"),
            ("decision", "value"),
            ("audit", "digest"),
            ("enrollment", "publication"),
            ("enrollment", "domain"),
            ("enrollment", "roster"),
        ] {
            let d = tempfile::tempdir().unwrap();
            let p = d.path().join("j.db");
            let mut j = Journal::provision(&p, roster(9).0).unwrap();
            let v = [7; 32];
            j.publish(1, v, &votes(1, v)).unwrap();
            j.db.execute_batch("PRAGMA ignore_check_constraints=ON")
                .unwrap();
            j.db.execute(
                &format!("UPDATE {table} SET {column}=zeroblob(1048576)"),
                [],
            )
            .unwrap();
            assert!(j.recover().is_err());
            assert!(j.publish(1, v, &votes(1, v)).is_err());
        }
        println!("partial record loss masks: 6; oversized field controls: 7");
    }
    #[test]
    fn marker_failure_is_atomic_and_old_schema_fails_closed() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("j.db");
        let mut j = Journal::provision(&p, roster(9).0).unwrap();
        j.db.execute_batch("CREATE TRIGGER fail_marker BEFORE UPDATE ON enrollment BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
        let v = [7; 32];
        let av = votes(1, v);
        assert!(j.publish(1, v, &av).is_err());
        assert!(j.recover().unwrap().is_none());
        j.db.execute_batch("DROP TRIGGER fail_marker;").unwrap();
        assert!(matches!(j.publish(1, v, &av).unwrap(), Publication::New(_)));
        drop(j);
        let old = d.path().join("old.db");
        let db = Connection::open(&old).unwrap();
        db.execute_batch(
            "CREATE TABLE enrollment(slot INTEGER PRIMARY KEY,domain BLOB,roster BLOB);",
        )
        .unwrap();
        drop(db);
        assert!(Journal::open(&old, roster(9).0).is_err());
        assert!(Journal::provision(&old, roster(9).0).is_err());
    }
    #[test]
    fn concurrent_publication() {
        use std::sync::{Arc, Barrier};
        for same in [true, false] {
            for _ in 0..16 {
                let d = tempfile::tempdir().unwrap();
                let p = d.path().join("j.db");
                let _j = Journal::provision(&p, roster(9).0).unwrap();
                let barrier = Arc::new(Barrier::new(2));
                let hs: Vec<_> = (0..2)
                    .map(|i| {
                        let p = p.clone();
                        let gate = barrier.clone();
                        std::thread::spawn(move || {
                            let mut j = Journal::open(&p, roster(9).0).unwrap();
                            let v = [if same { 7 } else { 7 + i }; 32];
                            let av = votes(1, v);
                            gate.wait();
                            j.publish(1, v, &av).unwrap()
                        })
                    })
                    .collect();
                let out: Vec<_> = hs.into_iter().map(|h| h.join().unwrap()).collect();
                assert_eq!(
                    out.iter()
                        .filter(|o| matches!(o, Publication::New(_)))
                        .count(),
                    1
                );
                assert_eq!(
                    out.iter()
                        .filter(|o| matches!(o, Publication::Replay(_)))
                        .count(),
                    usize::from(same)
                );
                assert_eq!(
                    out.iter()
                        .filter(|o| matches!(o, Publication::Conflict))
                        .count(),
                    usize::from(!same)
                );
                let mut j = Journal::open(&p, roster(9).0).unwrap();
                assert!(j.recover().unwrap().is_some());
            }
        }
        println!("decision journal: 32 two-worker contention trials");
    }
}
