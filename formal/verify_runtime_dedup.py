"""SQLite logical scale reference; physical actor creation is NOT transactional."""
import sqlite3
import tempfile
import subprocess
import sys
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

MAX = 2**63-1

def connect(path):
    return sqlite3.connect(path, isolation_level=None, timeout=10)

def init(path):
    db = connect(path)
    db.executescript('''PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
    CREATE TABLE state(boot INTEGER, generation INTEGER, replicas INTEGER);
    INSERT INTO state VALUES(1,1,1);
    CREATE TABLE receipt(key TEXT PRIMARY KEY, boot INTEGER, expected INTEGER,
      replicas INTEGER, result INTEGER);''')
    db.close()

def apply(path, key, boot, expected, replicas, barrier=None, crash=None):
    db = connect(path)
    try:
        db.execute('PRAGMA synchronous=FULL')
        if barrier is not None:
            barrier.wait(timeout=10)
        db.execute('BEGIN IMMEDIATE')
        old = db.execute('SELECT boot,expected,replicas,result FROM receipt WHERE key=?',(key,)).fetchone()
        if old is not None:
            db.rollback()
            return ('replay',old[3]) if old[:3] == (boot,expected,replicas) else ('conflict',None)
        current = db.execute('SELECT boot,generation,replicas FROM state').fetchone()
        if not key or not 0 < expected < MAX or not 1 <= replicas <= 100000 or current[:2] != (boot,expected):
            db.rollback()
            return 'rejected',None
        result = expected+1
        db.execute('UPDATE state SET generation=?,replicas=?',(result,replicas))
        if crash == 'state':
            import os; os._exit(77)
        db.execute('INSERT INTO receipt VALUES(?,?,?,?,?)',(key,boot,expected,replicas,result))
        if crash == 'receipt':
            import os; os._exit(77)
        db.commit()
        if crash == 'commit':
            import os; os._exit(77)
        return 'applied',result
    finally:
        db.close()

def inspect(path):
    db = connect(path)
    try:
        assert db.execute('PRAGMA integrity_check').fetchone() == ('ok',)
        return db.execute('SELECT * FROM state').fetchone(), db.execute('SELECT COUNT(*) FROM receipt').fetchone()[0]
    finally:
        db.close()

def main():
    same = competing = conflicts = stale = crash_checks = 0
    with tempfile.TemporaryDirectory() as root, ThreadPoolExecutor(max_workers=2) as pool:
        for i in range(32):
            p = Path(root)/f'same{i}.db'; init(p)
            b = Barrier(2)
            fs = [pool.submit(apply,p,'a',1,1,3,b) for _ in range(2)]
            assert sorted(f.result(timeout=20) for f in fs) == [('applied',2),('replay',2)]
            assert inspect(p) == ((1,2,3),1); same += 1
            assert apply(p,'a',1,1,4) == ('conflict',None)
            assert inspect(p) == ((1,2,3),1); conflicts += 1
            db = connect(p); db.execute('UPDATE state SET boot=2,generation=1'); db.close()
            assert apply(p,'a',1,1,3) == ('replay',2)
            assert apply(p,'b',1,1,3) == ('rejected',None)
            assert inspect(p) == ((2,1,3),1); stale += 1
            p = Path(root)/f'race{i}.db'; init(p); b = Barrier(2)
            fs = [pool.submit(apply,p,k,1,1,3,b) for k in ('a','b')]
            assert sorted(f.result(timeout=20)[0] for f in fs) == ['applied','rejected']
            assert inspect(p) == ((1,2,3),1); competing += 1
        for stage in ('state','receipt','commit'):
            for i in range(4):
                p = Path(root)/f'{stage}{i}.db'; init(p)
                r = subprocess.run([sys.executable,__file__,'crash',str(p),stage],timeout=10)
                assert r.returncode == 77
                assert inspect(p) == (((1,2,3),1) if stage=='commit' else ((1,1,1),0))
                assert apply(p,'a',1,1,3) == (('replay',2) if stage=='commit' else ('applied',2))
                assert inspect(p) == ((1,2,3),1); crash_checks += 1
    print(f'SQLite {sqlite3.sqlite_version}: same_key={same} competing_keys={competing} conflicts={conflicts} boot_fences={stale} crash_recovery={crash_checks}')

if __name__ == '__main__':
    if len(sys.argv)>1:
        apply(sys.argv[2],'a',1,1,3,crash=sys.argv[3])
    else:
        main()
