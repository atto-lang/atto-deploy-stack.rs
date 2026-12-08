"""SQLite reference for desired-state capacity and atomic audit publication."""
import sqlite3
import tempfile
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

CAP = 8

def connect(path):
    return sqlite3.connect(path, isolation_level=None, timeout=10)

def update(path, group, expected, replicas, barrier=None, fail=False):
    db = connect(path)
    try:
        if barrier is not None:
            barrier.wait(timeout=10)
        db.execute('BEGIN IMMEDIATE')
        row = db.execute('SELECT revision FROM desired WHERE name=?', (group,)).fetchone()
        revision = row[0] if row else 0
        if revision != expected:
            db.rollback()
            return 'conflict'
        if row is None and db.execute('SELECT COUNT(*) FROM desired').fetchone()[0] >= CAP:
            db.rollback()
            return 'capacity'
        db.execute('INSERT INTO desired VALUES(?,?,?,NULL) ON CONFLICT(name) DO UPDATE SET revision=excluded.revision, replicas=excluded.replicas', (group, revision+1, replicas))
        db.execute('INSERT INTO audit VALUES(?,?,?)', (group, revision+1, None if fail else replicas))
        db.commit()
        return 'ok'
    except sqlite3.IntegrityError:
        db.rollback()
        return 'audit-failure'
    finally:
        db.close()

def main():
    races = rollback = updates = conflicts = 0
    with tempfile.TemporaryDirectory() as root, ThreadPoolExecutor(max_workers=2) as pool:
        for i in range(64):
            path = Path(root) / f'{i}.db'
            db = connect(path)
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('CREATE TABLE desired(name TEXT PRIMARY KEY, revision INTEGER NOT NULL, replicas INTEGER NOT NULL, pending TEXT)')
            db.execute('CREATE TABLE audit(name TEXT, revision INTEGER, replicas INTEGER NOT NULL)')
            db.executemany('INSERT INTO desired VALUES(?,1,1,?)', [(str(k), 'ticket' if k==0 else None) for k in range(CAP-1)])
            barrier = Barrier(2)
            futures = [pool.submit(update,path,g,0,2,barrier) for g in ('a','b')]
            assert sorted(f.result(timeout=20) for f in futures) == ['capacity','ok']
            assert db.execute('SELECT COUNT(*) FROM desired').fetchone()[0] == CAP
            assert db.execute('SELECT COUNT(*) FROM audit').fetchone()[0] == 1
            races += 1
            assert update(path,'0',1,3,fail=True) == 'audit-failure'
            assert db.execute("SELECT revision,replicas,pending FROM desired WHERE name='0'").fetchone() == (1,1,'ticket')
            assert db.execute('SELECT COUNT(*) FROM audit').fetchone()[0] == 1
            rollback += 1
            assert update(path,'0',1,3) == 'ok'
            assert db.execute("SELECT revision,replicas,pending FROM desired WHERE name='0'").fetchone() == (2,3,'ticket')
            assert db.execute('SELECT COUNT(*) FROM audit').fetchone()[0] == 2
            updates += 1
            assert update(path,'0',1,4) == 'conflict'
            assert db.execute("SELECT revision,replicas,pending FROM desired WHERE name='0'").fetchone() == (2,3,'ticket')
            assert db.execute('SELECT COUNT(*) FROM audit').fetchone()[0] == 2
            conflicts += 1
            db.close()
    print(f'SQLite {sqlite3.sqlite_version}: races={races} audit_rollbacks={rollback} updates_at_capacity={updates} stale_revision_rejections={conflicts}')

if __name__ == '__main__':
    main()
