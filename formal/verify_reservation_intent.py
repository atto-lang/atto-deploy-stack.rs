"""Standalone SQLite reference; not a Rust implementation refinement test."""
import sqlite3
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier


def connect(path):
    return sqlite3.connect(path, isolation_level=None, timeout=10)


def claim(path, key, revision, barrier=None, fail=False):
    db = connect(path)
    try:
        if barrier:
            barrier.wait(timeout=10)
        db.execute('BEGIN IMMEDIATE')
        ticket = db.execute('SELECT key, revision, payload FROM ticket').fetchone()
        if ticket is None or ticket[:2] != (key, revision):
            db.rollback()
            return 'rejected', None
        old = db.execute('SELECT payload FROM intent WHERE key=?', (key,)).fetchone()
        if old is not None:
            db.commit()
            return ('replay', old[0]) if old[0] == ticket[2] else ('conflict', None)
        db.execute('INSERT INTO intent VALUES (?, ?)', (key, ticket[2]))
        db.execute('INSERT INTO audit VALUES (?)', (None if fail else key,))
        db.commit()
        return 'created', ticket[2]
    except sqlite3.IntegrityError:
        db.rollback()
        return 'rollback', None
    finally:
        db.close()


def main():
    count = 0
    with tempfile.TemporaryDirectory() as root, ThreadPoolExecutor(max_workers=2) as pool:
        for i in range(64):
            path = Path(root) / f'{i}.sqlite'
            with connect(path) as db:
                db.executescript('''PRAGMA journal_mode=WAL;
                CREATE TABLE desired(revision INTEGER, replicas INTEGER);
                CREATE TABLE ticket(key TEXT PRIMARY KEY, revision INTEGER, payload TEXT);
                CREATE TABLE intent(key TEXT PRIMARY KEY, payload TEXT);
                CREATE TABLE audit(key TEXT NOT NULL);
                INSERT INTO desired VALUES(1, 2);
                INSERT INTO ticket VALUES('k', 1, 'boot:1;group:1;replicas:2');
                UPDATE desired SET revision=2, replicas=3;''')
                assert claim(path, 'k', 2)[0] == 'rejected'
                assert claim(path, 'wrong', 1)[0] == 'rejected'
                assert claim(path, 'k', 1, fail=True)[0] == 'rollback'
                assert db.execute('SELECT COUNT(*) FROM intent').fetchone() == (0,)
                assert db.execute('SELECT COUNT(*) FROM audit').fetchone() == (0,)
                barrier = Barrier(2)
                jobs = [pool.submit(claim, path, 'k', 1, barrier) for _ in range(2)]
                results = [j.result(timeout=20) for j in jobs]
                assert sorted(r[0] for r in results) == ['created', 'replay']
                assert all(r[1] == 'boot:1;group:1;replicas:2' for r in results)
                assert db.execute('SELECT COUNT(*) FROM intent').fetchone() == (1,)
                assert db.execute('SELECT COUNT(*) FROM audit').fetchone() == (1,)
                assert db.execute('SELECT * FROM desired').fetchone() == (2, 3)
                assert claim(path, 'k', 1)[0] == 'replay'
                db.execute('DELETE FROM ticket')
                assert claim(path, 'k', 1)[0] == 'rejected'
                assert db.execute('SELECT COUNT(*) FROM audit').fetchone() == (1,)
                count += 6
            db.close()
    print(f'SQLite {sqlite3.sqlite_version}: {count} scenario checks across 64 independent databases')


if __name__ == '__main__':
    main()
