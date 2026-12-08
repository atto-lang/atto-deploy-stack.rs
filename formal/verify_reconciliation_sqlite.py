"""SQLite transaction reference, not execution of the Rust ledger."""
import os
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path


def connect(path):
    db = sqlite3.connect(path, isolation_level=None)
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=FULL')
    return db


def apply(db, sequence, status, payload):
    db.execute('BEGIN IMMEDIATE')
    try:
        old_status, old_sequence = db.execute('SELECT status, sequence FROM operations').fetchone()
        if old_status not in ('accepted', 'running') or sequence <= old_sequence:
            raise ValueError('stale or terminal')
        db.execute('UPDATE operations SET status=?, sequence=?', (status, sequence))
        db.execute('INSERT INTO audit(status, payload) VALUES(?, ?)', (status, payload))
        db.execute('COMMIT')
    except BaseException:
        if db.in_transaction:
            db.execute('ROLLBACK')
        raise


def read(db):
    return (db.execute('SELECT status,sequence FROM operations').fetchone(),
            db.execute('SELECT count(*) FROM audit').fetchone()[0])


def check(condition):
    if not condition:
        raise RuntimeError('transaction invariant violated')


def child(path, committed):
    db = connect(path)
    if committed:
        apply(db, b'\x00' * 7 + b'\x01', 'running', b'')
    else:
        db.execute('BEGIN IMMEDIATE')
        db.execute('UPDATE operations SET status=\'running\', sequence=?', (b'\x00' * 7 + b'\x01',))
        db.execute('INSERT INTO audit(status,payload) VALUES(\'running\',x\'\')')
    os._exit(91)


def main():
    with tempfile.TemporaryDirectory() as temp:
        path = str(Path(temp) / 'ledger.sqlite')
        db = connect(path)
        db.executescript('CREATE TABLE operations(status TEXT, sequence BLOB); CREATE TABLE audit(status TEXT, payload BLOB);')
        db.execute('INSERT INTO operations VALUES(?,?)', ('accepted', bytes(8)))
        db.close()
        for committed in (False, True):
            process = subprocess.run([sys.executable, __file__, path, str(int(committed))], check=False)
            check(process.returncode == 91)
            db = connect(path)
            expected = (('running', b'\x00' * 7 + b'\x01'), 1) if committed else (('accepted', bytes(8)), 0)
            check(read(db) == expected)
            db.close()
        db = connect(path)
        before = read(db)
        db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        pages = db.execute('PRAGMA page_count').fetchone()[0]
        db.execute(f'PRAGMA max_page_count={pages}')
        try:
            apply(db, bytes([255])*8, 'converged', bytes(1024*1024))
        except sqlite3.Error as error:
            check(error.sqlite_errorcode == sqlite3.SQLITE_FULL)
        else:
            raise RuntimeError('expected SQLITE_FULL')
        check(read(db) == before)
        db.close()
        db = connect(path)
        check(read(db) == before)
        apply(db, bytes([255])*8, 'converged', b'')
        check(read(db) == (('converged', bytes([255])*8), 2))
        try:
            apply(db, bytes(8), 'running', b'')
        except ValueError:
            pass
        else:
            raise RuntimeError('terminal replay accepted')
        check(read(db) == (('converged', bytes([255])*8), 2))
        db.close()
    print('SQLite reference: abrupt exit before/after commit, SQLITE_FULL rollback and reopen, u64 max, terminal replay: PASS')


if __name__ == '__main__':
    if len(sys.argv) == 3:
        child(sys.argv[1], sys.argv[2] == '1')
    else:
        main()
