"""Independent quota and audit transaction reference; not production Rust."""
import sqlite3
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def require(value):
    if not value:
        raise RuntimeError('quota invariant')


def connect(path):
    db = sqlite3.connect(path, isolation_level=None, timeout=10)
    db.execute('PRAGMA synchronous=FULL')
    return db


def change(db, process, group, expected, fault=False):
    db.execute('BEGIN IMMEDIATE')
    try:
        row = db.execute('SELECT revision FROM desired WHERE process=? AND name=?', (process, group)).fetchone()
        if (row[0] if row else 0) != expected:
            db.execute('ROLLBACK')
            return 'conflict'
        if row is None:
            total = db.execute('SELECT count(*) FROM desired').fetchone()[0]
            local = db.execute('SELECT count(*) FROM desired WHERE process=?', (process,)).fetchone()[0]
            if total >= 4 or local >= 2:
                db.execute('ROLLBACK')
                return 'capacity'
        db.execute('INSERT INTO desired VALUES(?,?,?) ON CONFLICT(process,name) DO UPDATE SET revision=excluded.revision', (process, group, expected+1))
        if fault:
            db.execute('INSERT INTO audit VALUES(NULL)')
        else:
            db.execute('INSERT INTO audit VALUES(?)', (group,))
        db.execute('COMMIT')
        return 'ok'
    except sqlite3.IntegrityError:
        db.execute('ROLLBACK')
        return 'fault'


def race(path, calls):
    barrier = threading.Barrier(2)
    def worker(call):
        db = connect(path)
        try:
            barrier.wait(timeout=10)
            return change(db, *call)
        finally:
            db.close()
    with ThreadPoolExecutor(max_workers=2) as pool:
        return sorted(pool.map(worker, calls))


def main():
    races = checks = 0
    for _ in range(12):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'ledger.sqlite'
            db = connect(path)
            try:
                db.executescript('PRAGMA journal_mode=WAL; CREATE TABLE desired(process TEXT,name TEXT,revision INTEGER,PRIMARY KEY(process,name)); CREATE TABLE audit(name TEXT NOT NULL);')
                require(change(db,'A','first',0)=='ok')
                require(race(path,[('A','second',0),('A','third',0)])==['capacity','ok']); races+=1
                require(change(db,'B','first',0)=='ok')
                require(race(path,[('B','second',0),('C','first',0)])==['capacity','ok']); races+=1
                require(race(path,[('A','first',1),('A','first',1)])==['conflict','ok']); races+=1
                before = db.execute('SELECT * FROM desired ORDER BY process,name').fetchall()
                require(change(db,'A','first',2,True)=='fault')
                require(db.execute('SELECT * FROM desired ORDER BY process,name').fetchall()==before); checks+=1
                require(len(before)==4 and sum(r[0]=='A' for r in before)==2); checks+=1
                require(db.execute('SELECT count(*) FROM audit').fetchone()[0]==5); checks+=1
            finally:
                db.close()
            db=connect(path)
            try:
                require(db.execute('SELECT * FROM desired ORDER BY process,name').fetchall()==before); checks+=1
            finally:
                db.close()
    print(f'{races} two-connection races; {checks} rollback/capacity/audit/reopen checks passed')

if __name__=='__main__':
    main()
