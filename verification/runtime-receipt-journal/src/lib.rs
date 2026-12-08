//! Independent logical runtime journal. Not a physical actor scheduler.
//! Authentication is an already-verified boundary input, not a credential API.
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Command {
    pub boot: [u8; 16],
    pub key: [u8; 16],
    pub expected: u64,
    pub replicas: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub command: Command,
    pub resulting_generation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision { Applied(Receipt), Replay(Receipt), Denied }

pub struct Journal { db: Connection }

fn unpack(bytes: Vec<u8>) -> Result<u64> {
    Ok(u64::from_be_bytes(bytes.try_into().map_err(|_| "invalid generation bytes")?))
}

impl Journal {
    pub fn open(path: &std::path::Path, initial_boot: [u8;16], initial_generation: u64) -> Result<Self> {
        if initial_boot == [0;16] || initial_generation == 0 { return Err("invalid initial identity".into()); }
        let mut db = Connection::open(path)?;
        db.busy_timeout(std::time::Duration::from_secs(5))?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS state(slot INTEGER PRIMARY KEY CHECK(slot=1),
              boot BLOB NOT NULL CHECK(length(boot)=16), generation BLOB NOT NULL CHECK(length(generation)=8),
              replicas INTEGER NOT NULL CHECK(replicas BETWEEN 1 AND 100000));
            CREATE TABLE IF NOT EXISTS receipts(key BLOB PRIMARY KEY NOT NULL CHECK(length(key)=16),
              boot BLOB NOT NULL CHECK(length(boot)=16), expected BLOB NOT NULL CHECK(length(expected)=8),
              replicas INTEGER NOT NULL CHECK(replicas BETWEEN 1 AND 100000),
              result BLOB NOT NULL CHECK(length(result)=8));
            CREATE TABLE IF NOT EXISTS audit(key BLOB PRIMARY KEY NOT NULL CHECK(length(key)=16));")?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute("INSERT OR IGNORE INTO state VALUES(1,?1,?2,1)",
            params![initial_boot.as_slice(), initial_generation.to_be_bytes().as_slice()])?;
        tx.commit()?;
        Ok(Self { db })
    }

    pub fn apply(&mut self, authenticated: bool, command: Command) -> Result<Decision> {
        if !authenticated || !Self::valid(command) { return Ok(Decision::Denied); }
        let tx = self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (boot, generation): (Vec<u8>,Vec<u8>) = tx.query_row(
            "SELECT boot,generation FROM state WHERE slot=1", [], |r| Ok((r.get(0)?,r.get(1)?)))?;
        // Ordinary mutation cannot return a receipt for an obsolete boot.
        if boot.as_slice() != command.boot { return Ok(Decision::Denied); }
        if let Some(receipt) = Self::lookup(&tx, command)? {
            tx.commit()?;
            return Ok(Decision::Replay(receipt));
        }
        let exists: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM receipts WHERE key=?1)",
            [command.key.as_slice()], |r| r.get(0))?;
        if exists || unpack(generation)? != command.expected { return Ok(Decision::Denied); }
        let Some(next) = command.expected.checked_add(1) else { return Ok(Decision::Denied); };
        let changed = tx.execute("UPDATE state SET generation=?1,replicas=?2 WHERE slot=1",
            params![next.to_be_bytes().as_slice(),command.replicas])?;
        if changed != 1 { return Err("state row missing".into()); }
        tx.execute("INSERT INTO receipts VALUES(?1,?2,?3,?4,?5)",
            params![command.key.as_slice(), command.boot.as_slice(), command.expected.to_be_bytes().as_slice(),
                command.replicas,next.to_be_bytes().as_slice()])?;
        tx.execute("INSERT INTO audit VALUES(?1)",[command.key.as_slice()])?;
        tx.commit()?;
        Ok(Decision::Applied(Receipt { command, resulting_generation: next }))
    }

    fn valid(c: Command) -> bool {
        c.boot != [0;16] && c.key != [0;16] && c.expected > 0 && (1..=100000).contains(&c.replicas)
    }

    fn lookup(db: &Connection, c: Command) -> Result<Option<Receipt>> {
        type Row = (Vec<u8>,Vec<u8>,u32,Vec<u8>);
        let row: Option<Row> = db.query_row(
            "SELECT boot,expected,replicas,result FROM receipts WHERE key=?1", [c.key.as_slice()],
            |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
        let Some((boot, expected, replicas, result)) = row else { return Ok(None); };
        if boot.as_slice() != c.boot || unpack(expected)? != c.expected || replicas != c.replicas {
            return Ok(None);
        }
        let next = unpack(result)?;
        if c.expected.checked_add(1) != Some(next) { return Err("corrupt receipt".into()); }
        Ok(Some(Receipt { command:c, resulting_generation:next }))
    }

    /// Historical receipt lookup is read-only and does not require current boot.
    pub fn recover(&self, authenticated: bool, command: Command) -> Result<Option<Receipt>> {
        if !authenticated || !Self::valid(command) { return Ok(None); }
        Self::lookup(&self.db, command)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};
    fn cmd(key: u8, expected: u64) -> Command {
        Command { boot:[1;16],key:[key;16],expected,replicas:3 }
    }
    fn state(j: &Journal) -> (u64,u32,i64,i64) {
        let (g,r):(Vec<u8>,u32)=j.db.query_row("SELECT generation,replicas FROM state WHERE slot=1",[],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
        (unpack(g).unwrap(),r,
         j.db.query_row("SELECT count(*) FROM receipts",[],|r|r.get(0)).unwrap(),
         j.db.query_row("SELECT count(*) FROM audit",[],|r|r.get(0)).unwrap())
    }

    #[test]
    fn full_unsigned_range_and_exhaustion() {
        for start in [1, (1u64<<53)+1, 1u64<<63, u64::MAX-1] {
            let temp=tempfile::tempdir().unwrap();let p=temp.path().join("j.db");
            let mut j=Journal::open(&p,[1;16],start).unwrap();let c=cmd(1,start);
            let receipt=Receipt{command:c,resulting_generation:start+1};
            assert_eq!(j.apply(true,c).unwrap(),Decision::Applied(receipt));
            assert_eq!(j.apply(true,c).unwrap(),Decision::Replay(receipt));
            drop(j);
            let mut j=Journal::open(&p,[1;16],1).unwrap();
            assert_eq!(j.recover(true,c).unwrap(),Some(receipt));
            if start==u64::MAX-1 {
                assert_eq!(j.apply(true,cmd(2,u64::MAX)).unwrap(),Decision::Denied);
            }
            assert_eq!(state(&j),(start+1,3,1,1));
        }
    }

    #[test]
    fn contention_exactly_one_logical_publication() {
        for same in [true,false] {
            for _ in 0..24 {
                let t=tempfile::tempdir().unwrap();let p=t.path().join("j.db");
                let j=Journal::open(&p,[1;16],1).unwrap();
                let gate=Arc::new(Barrier::new(2));
                let handles:Vec<_>=(0..2).map(|i| {
                    let path=p.clone();let gate=gate.clone();
                    std::thread::spawn(move || {
                        let mut j=Journal::open(&path,[1;16],1).unwrap();
                        gate.wait();
                        j.apply(true,cmd(if same {1}else{i+1},1)).unwrap()
                    })
                }).collect();
                let decisions:Vec<_>=handles.into_iter().map(|h|h.join().unwrap()).collect();
                assert_eq!(decisions.iter().filter(|d|matches!(d,Decision::Applied(_))).count(),1);
                assert_eq!(decisions.iter().filter(|d|matches!(d,Decision::Replay(_))).count(),usize::from(same));
                assert_eq!(state(&j),(2,3,1,1));
            }
        }
    }

    #[test]
    fn rollback_and_historical_recovery() {
        let t=tempfile::tempdir().unwrap();let p=t.path().join("j.db");
        let mut j=Journal::open(&p,[1;16],1).unwrap();let c=cmd(1,1);
        j.db.execute_batch("CREATE TRIGGER fail BEFORE INSERT ON audit BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
        assert!(j.apply(true,c).is_err());
        assert_eq!(state(&j),(1,1,0,0));
        j.db.execute_batch("DROP TRIGGER fail;").unwrap();
        assert_eq!(j.apply(false,c).unwrap(),Decision::Denied);
        let Decision::Applied(receipt)=j.apply(true,c).unwrap() else { panic!("apply"); };
        let mut different=c;different.replicas=4;
        assert_eq!(j.apply(true,different).unwrap(),Decision::Denied);
        assert_eq!(j.recover(true,different).unwrap(),None);
        j.db.execute("UPDATE state SET boot=?1,generation=?2 WHERE slot=1",
            params![[2u8;16].as_slice(),1u64.to_be_bytes().as_slice()]).unwrap();
        assert_eq!(j.apply(true,c).unwrap(),Decision::Denied);
        assert_eq!(j.recover(false,c).unwrap(),None);
        assert_eq!(j.recover(true,c).unwrap(),Some(receipt));
        assert_eq!(state(&j),(1,3,1,1));
    }
}
