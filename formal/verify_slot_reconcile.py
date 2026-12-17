"""Two durable stores: simulated provider effects, not real actor creation."""
import sqlite3
import tempfile
import subprocess
import sys
from pathlib import Path
from threading import Barrier
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

MAX = 2**63 - 1

@contextmanager
def tx(path):
    db = sqlite3.connect(path, isolation_level=None, timeout=10)
    try:
        db.execute('PRAGMA synchronous=FULL')
        db.execute('BEGIN IMMEDIATE')
        yield db
        db.commit()
    finally:
        db.close()

def init(root):
    c, p = root / 'controller.db', root / 'provider.db'
    for path, schema in [(c, "CREATE TABLE slot(epoch INTEGER, phase TEXT); INSERT INTO slot VALUES(0,'idle');"),
                         (p, "CREATE TABLE slot(epoch INTEGER, phase TEXT); INSERT INTO slot VALUES(0,'dead');")]:
        with sqlite3.connect(path) as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.executescript(schema)
    return c, p

def read(path):
    with tx(path) as db:
        return db.execute('SELECT epoch,phase FROM slot').fetchone()

def control(path, action, epoch=0):
    with tx(path) as db:
        e, phase = db.execute('SELECT epoch,phase FROM slot').fetchone()
        if action == 'allocate' and phase == 'idle' and e < MAX:
            result = (e+1, 'starting')
        elif action == 'retire' and phase in ('starting','live'):
            result = (e, 'stopping')
        elif action == 'start_ack' and epoch == e and phase == 'starting':
            result = (e, 'live')
        elif action == 'stop_ack' and epoch == e and phase == 'stopping':
            result = (e, 'idle')
        else:
            return False
        db.execute('UPDATE slot SET epoch=?,phase=?', result)
        return True

def provider(path, action, epoch, barrier=None):
    if barrier is not None:
        barrier.wait(timeout=10)
    with tx(path) as db:
        e, phase = db.execute('SELECT epoch,phase FROM slot').fetchone()
        if epoch <= 0 or epoch > MAX or epoch < e:
            return 'stale'
        if epoch == e:
            if action == 'start':
                return 'live' if phase == 'live' else 'dead'
            if action == 'stop':
                db.execute("UPDATE slot SET phase='dead'")
                return 'dead'
        elif epoch == e+1 and phase == 'dead':
            result = 'live' if action == 'start' else 'dead'
            db.execute('UPDATE slot SET epoch=?,phase=?', (epoch,result))
            return result
        return 'conflict'

def main():
    races = reuse = crashes = 0
    with tempfile.TemporaryDirectory() as tmp, ThreadPoolExecutor(max_workers=2) as pool:
        for i in range(32):
            root = Path(tmp)/str(i); root.mkdir(); c,p = init(root)
            assert control(c,'allocate') and control(c,'retire')
            b = Barrier(2)
            a = pool.submit(provider,p,'start',1,b)
            z = pool.submit(provider,p,'stop',1,b)
            assert a.result(timeout=20) in ('live','dead') and z.result(timeout=20) == 'dead'
            assert read(p) == (1,'dead')
            assert provider(p,'start',1) == 'dead'
            assert not control(c,'start_ack',1)
            assert control(c,'stop_ack',1)
            races += 1
            assert control(c,'allocate') and provider(p,'start',2) == 'live'
            assert not control(c,'stop_ack',1) and not control(c,'start_ack',1)
            assert provider(p,'stop',1) == 'stale' and provider(p,'start',1) == 'stale'
            assert control(c,'start_ack',2) and read(c) == (2,'live') and read(p) == (2,'live')
            reuse += 1
        for i in range(8):
            root = Path(tmp)/f'crash{i}'; root.mkdir(); c,p = init(root)
            assert control(c,'allocate')
            for action, ack, phase in [('start','start_ack','live'),('stop','stop_ack','dead')]:
                if action == 'stop': assert control(c,'retire')
                r = subprocess.run([sys.executable,__file__,'crash',str(p),action],timeout=10)
                assert r.returncode == 77 and read(p) == (1,phase)
                assert read(c) == (1,'starting' if action == 'start' else 'stopping')
                assert provider(p,action,1) == phase and control(c,ack,1)
                crashes += 1
            assert read(c) == (1,'idle') and read(p) == (1,'dead')
    print(f'SQLite {sqlite3.sqlite_version}: races={races} reuse={reuse} lost_ack_crashes={crashes}')

if __name__ == '__main__':
    if len(sys.argv) > 1:
        import os
        provider(Path(sys.argv[2]),sys.argv[3],1)
        os._exit(77)
    main()
