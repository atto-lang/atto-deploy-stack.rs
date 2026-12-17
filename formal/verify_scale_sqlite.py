"""SQLite reservation CAS reference; not a Rust implementation test."""
import concurrent.futures
import sqlite3
import tempfile
import threading
from pathlib import Path


def connect(path):
    return sqlite3.connect(path, timeout=10, isolation_level=None)


def reserve(path, barrier, ticket):
    with connect(path) as db:
        barrier.wait(timeout=10)
        db.execute('BEGIN IMMEDIATE')
        changed = db.execute('UPDATE desired SET pending=? WHERE id=1 AND pending IS NULL', (ticket,)).rowcount
        observed = db.execute('SELECT pending FROM desired WHERE id=1').fetchone()[0]
        db.commit()
        return changed, observed


def settle(db, ticket):
    return db.execute('UPDATE desired SET pending=NULL WHERE id=1 AND pending=?', (ticket,)).rowcount


def main():
    races = stale = rollback = 0
    with tempfile.TemporaryDirectory() as tmp, concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        for i in range(64):
            path = Path(tmp) / f'{i}.db'
            db = connect(path)
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('CREATE TABLE desired(id INTEGER PRIMARY KEY, pending TEXT)')
            db.execute('INSERT INTO desired VALUES(1,NULL)')
            barrier = threading.Barrier(2)
            a = pool.submit(reserve, path, barrier, 'A')
            b = pool.submit(reserve, path, barrier, 'B')
            results = [a.result(timeout=20), b.result(timeout=20)]
            assert sum(x[0] for x in results) == 1
            assert results[0][1] == results[1][1]
            winner = results[0][1]
            races += 1
            db.execute('BEGIN IMMEDIATE')
            assert settle(db, winner) == 1
            db.rollback()
            assert db.execute('SELECT pending FROM desired WHERE id=1').fetchone()[0] == winner
            rollback += 1
            db.execute('BEGIN IMMEDIATE')
            assert settle(db, winner) == 1
            assert db.execute('UPDATE desired SET pending=? WHERE id=1 AND pending IS NULL', ('next',)).rowcount == 1
            db.commit()
            db.close()
            db = connect(path)
            db.execute('BEGIN IMMEDIATE')
            assert settle(db, winner) == 0
            assert db.execute('SELECT pending FROM desired WHERE id=1').fetchone()[0] == 'next'
            db.rollback()
            stale += 1
            # Negative control: a settlement without the ticket fence clears the successor.
            db.execute('BEGIN IMMEDIATE')
            assert db.execute('UPDATE desired SET pending=NULL WHERE id=1').rowcount == 1
            assert db.execute('SELECT pending FROM desired WHERE id=1').fetchone()[0] is None
            db.rollback()
            db.close()
    print(f'SQLite {sqlite3.sqlite_version}: {races} races, {rollback} rollback checks, {stale} stale-ticket rejections, {stale} negative controls detected')


if __name__ == '__main__':
    main()
