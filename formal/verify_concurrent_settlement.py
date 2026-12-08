"""Independent SQLite concurrency reference; not the Rust ledger implementation."""
import sqlite3
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path


def check(condition):
    if not condition:
        raise RuntimeError('transaction invariant failed')


def connect(path):
    db = sqlite3.connect(path, timeout=5, isolation_level=None)
    db.execute('PRAGMA synchronous=FULL')
    return db


def race(path, action):
    barrier = threading.Barrier(2)
    def worker(index):
        with closing(connect(path)) as db:
            barrier.wait(timeout=5)
            db.execute('BEGIN IMMEDIATE')
            try:
                result = action(db, index)
                db.execute('COMMIT')
                return result
            except BaseException:
                if db.in_transaction:
                    db.execute('ROLLBACK')
                raise
    with ThreadPoolExecutor(max_workers=2) as executor:
        return list(executor.map(worker, range(2)))


def main():
    for iteration in range(32):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'ledger.sqlite'
            db = connect(path)
            db.execute('PRAGMA journal_mode=WAL')
            db.executescript('CREATE TABLE desired(revision INTEGER, replicas INTEGER, ticket TEXT); CREATE TABLE operation(status TEXT, seq BLOB); CREATE TABLE audit(event TEXT); INSERT INTO desired VALUES(1,2,NULL); INSERT INTO operation VALUES(\'accepted\',zeroblob(8));')
            db.close()
            def reserve(db, index):
                existing = db.execute('SELECT ticket FROM desired').fetchone()[0]
                if existing is not None:
                    return existing
                ticket = f'ticket-{index}'
                db.execute('UPDATE desired SET ticket=? WHERE ticket IS NULL', (ticket,))
                return ticket
            keys = race(path, reserve)
            check(keys[0] == keys[1])
            def cas(db, index):
                return db.execute('UPDATE desired SET revision=2, replicas=? WHERE revision=1', (3+index,)).rowcount
            check(sorted(race(path, cas)) == [0, 1])
            def observe(db, index):
                status, seq = db.execute('SELECT status,seq FROM operation').fetchone()
                target = 'converged' if index == 0 else 'failed'
                incoming = (1).to_bytes(8, 'big')
                if status != 'accepted' or incoming <= seq:
                    return False
                db.execute('UPDATE operation SET status=?,seq=?', (target,incoming))
                db.execute('INSERT INTO audit VALUES(?)', (target,))
                return True
            check(sorted(race(path, observe)) == [False, True])
            db = connect(path)
            status, seq = db.execute('SELECT status,seq FROM operation').fetchone()
            check(seq == (1).to_bytes(8,'big'))
            check(db.execute('SELECT event FROM audit').fetchall() == [(status,)])
            revision, replicas, ticket = db.execute('SELECT * FROM desired').fetchone()
            check(revision == 2 and replicas in (3,4) and ticket == keys[0])
            db.close()
    print('32 databases; 96 two-connection races; 192 transactions; PASS')


if __name__ == '__main__':
    main()
