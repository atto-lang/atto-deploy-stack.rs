"""Single durable authority reference; acknowledgements are trusted fixtures."""
import sqlite3
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

MAX = 2**63 - 1


def connect(path):
    return sqlite3.connect(path, isolation_level=None, timeout=10)


def init(path, cap):
    db = connect(path)
    db.executescript('''PRAGMA journal_mode=WAL;
        CREATE TABLE authority(term INTEGER NOT NULL, cap INTEGER NOT NULL);
        CREATE TABLE slot(id INTEGER PRIMARY KEY, grp INTEGER, epoch INTEGER, phase INTEGER);
        INSERT INTO slot VALUES(0,0,0,0),(1,0,0,0),(2,1,0,0);''')
    db.execute('INSERT INTO authority VALUES(1,?)', (cap,))
    db.close()


def command(path, term, op, slot=0, epoch=0, barrier=None):
    db = connect(path)
    try:
        db.execute('PRAGMA synchronous=FULL')
        if barrier is not None:
            barrier.wait(timeout=10)
        db.execute('BEGIN IMMEDIATE')
        current, cap = db.execute('SELECT * FROM authority').fetchone()
        if term != current:
            return False
        if op == 'takeover':
            if term == MAX:
                return False
            db.execute('UPDATE authority SET term=?', (term+1,))
        else:
            group, e, phase = db.execute('SELECT grp,epoch,phase FROM slot WHERE id=?', (slot,)).fetchone()
            if e != epoch:
                return False
            if op == 'allocate' and phase == 0 and e < MAX:
                total, local = db.execute('SELECT COUNT(*),COALESCE(SUM(grp=?),0) FROM slot WHERE phase<>0', (group,)).fetchone()
                if total >= cap or local >= 1:
                    return False
                e, phase = e+1, 1
            elif op == 'start_ack' and phase == 1:
                phase = 2
            elif op == 'retire' and phase in (1,2):
                phase = 3
            elif op == 'stop_ack' and phase == 3:
                phase = 0
            else:
                return False
            db.execute('UPDATE slot SET epoch=?,phase=? WHERE id=?', (e,phase,slot))
        db.commit()
        return True
    finally:
        db.close()


def main():
    counts = dict(global_races=0, group_races=0, takeover_races=0, retained_capacity=0, stale_epoch=0, exhaustion=0)
    with tempfile.TemporaryDirectory() as tmp, ThreadPoolExecutor(max_workers=2) as pool:
        for i in range(32):
            for cap, slots, name in [(1,(0,2),'global_races'),(2,(0,1),'group_races')]:
                path = Path(tmp)/f'{name}{i}.db'
                init(path,cap)
                b = Barrier(2)
                fs = [pool.submit(command,path,1,'allocate',s,0,b) for s in slots]
                results = [f.result(timeout=20) for f in fs]
                assert sorted(results) == [False,True]
                winner, loser = (slots[0],slots[1]) if results[0] else (slots[1],slots[0])
                counts[name] += 1
                assert command(path,1,'retire',winner,1)
                assert not command(path,1,'allocate',loser,0)
                counts['retained_capacity'] += 1
                b = Barrier(2)
                fs = [pool.submit(command,path,1,'takeover',0,0,b) for _ in range(2)]
                assert sorted(f.result(timeout=20) for f in fs) == [False,True]
                assert not command(path,1,'stop_ack',winner,1)
                counts['takeover_races'] += 1
                assert command(path,2,'stop_ack',winner,1)
                assert not command(path,2,'allocate',winner,0)
                assert command(path,2,'allocate',winner,1)
                assert not command(path,2,'start_ack',winner,1)
                assert command(path,2,'start_ack',winner,2)
                counts['stale_epoch'] += 1
                db = connect(path)
                assert db.execute('PRAGMA integrity_check').fetchone() == ('ok',)
                db.execute('UPDATE authority SET term=?',(MAX,))
                db.execute('UPDATE slot SET epoch=?,phase=0 WHERE id=?',(MAX,winner))
                db.close()
                assert not command(path,MAX,'takeover')
                assert not command(path,MAX,'allocate',winner,MAX)
                counts['exhaustion'] += 1
    print('SQLite',sqlite3.sqlite_version,counts,'total',sum(counts.values()))


if __name__ == '__main__':
    main()
