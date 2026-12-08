"""Independent one-slot retention reference, not production actor effects."""
import sqlite3, tempfile, threading
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
MAX=2**64-1

def require(ok):
    if not ok: raise RuntimeError('retention invariant violated')

def enc(x): return x.to_bytes(8,'big')
def dec(x): return int.from_bytes(x,'big')
def connect(p):
    db=sqlite3.connect(p,timeout=10,isolation_level=None)
    db.execute('PRAGMA synchronous=FULL')
    return db

def init(p,epoch=0):
    with connect(p) as db:
        db.executescript('PRAGMA journal_mode=WAL; CREATE TABLE slot(id INTEGER PRIMARY KEY CHECK(id=1), high BLOB NOT NULL, floor BLOB NOT NULL, live INTEGER NOT NULL CHECK(live IN(0,1))); CREATE TABLE receipt(epoch BLOB PRIMARY KEY, live INTEGER NOT NULL); CREATE TABLE audit(epoch BLOB PRIMARY KEY);')
        db.execute('INSERT INTO slot VALUES(1,?,?,0)',(enc(epoch),enc(epoch)))

def apply(p,epoch,live,auth=True):
    if not auth or not 0<epoch<=MAX or live not in (0,1): return 'denied'
    with connect(p) as db:
        db.execute('BEGIN IMMEDIATE')
        high,floor,current=db.execute('SELECT high,floor,live FROM slot').fetchone(); high,floor=dec(high),dec(floor)
        if epoch<=floor: result='expired'
        else:
            old=db.execute('SELECT live FROM receipt WHERE epoch=?',(enc(epoch),)).fetchone()
            if old is not None: result='replay' if old[0]==live else 'denied'
            elif epoch!=high+1: result='denied'
            else:
                db.execute('UPDATE slot SET high=?,live=?',(enc(epoch),live))
                db.execute('INSERT INTO receipt VALUES(?,?)',(enc(epoch),live))
                db.execute('INSERT INTO audit VALUES(?)',(enc(epoch),)); result='new'
        db.commit();return result

def compact(p,through,authenticated=True,acknowledged=False,fault=False):
    # Acknowledgement is a trusted external precondition; not implemented here.
    if not authenticated or not acknowledged or not 0<=through<=MAX:return 'denied'
    with connect(p) as db:
        db.execute('BEGIN IMMEDIATE')
        high,floor,live=db.execute('SELECT high,floor,live FROM slot').fetchone();high,floor=dec(high),dec(floor)
        if through==floor: db.commit();return 'replay'
        # Conservative: compact only the entire history at a stopped slot.
        if live or through!=high or through<floor:db.rollback();return 'denied'
        try:
            db.execute('UPDATE slot SET floor=?',(enc(through),))
            db.execute('DELETE FROM receipt WHERE epoch<=?',(enc(through),))
            if fault:raise RuntimeError('injected before commit')
            db.commit();return 'compacted'
        except RuntimeError:
            db.rollback();return 'fault'

def inspect(p):
    with connect(p) as db:
        h,f,l=db.execute('SELECT high,floor,live FROM slot').fetchone()
        return dec(h),dec(f),l,db.execute('SELECT count(*) FROM receipt').fetchone()[0],db.execute('SELECT count(*) FROM audit').fetchone()[0]

def race(*fs):
    b=threading.Barrier(len(fs))
    def work(f):b.wait(timeout=10);return f()
    with ThreadPoolExecutor(max_workers=len(fs)) as pool:return list(pool.map(work,fs))

def main():
    races=checks=0
    with tempfile.TemporaryDirectory() as tmp:
        for i in range(24):
            p=Path(tmp)/f'{i}.db';init(p)
            require(apply(p,1,1)=='new');require(compact(p,1,acknowledged=True)=='denied');checks+=1
            require(apply(p,2,0)=='new');before=inspect(p)
            require(compact(p,2,acknowledged=False)=='denied');require(inspect(p)==before);checks+=1
            require(compact(p,2,acknowledged=True,fault=True)=='fault');require(inspect(p)==before);checks+=1
            got=race(lambda:compact(p,2,acknowledged=True),lambda:apply(p,1,1));require(got[0]=='compacted' and got[1] in ('replay','expired'));races+=1
            require(inspect(p)==(2,2,0,0,2));require(apply(p,1,1)=='expired');require(apply(p,2,0)=='expired');checks+=1
            got=race(lambda:apply(p,3,1),lambda:compact(p,2,acknowledged=True));require(got==['new','replay']);races+=1
            require(inspect(p)==(3,2,1,1,3));require(apply(p,3,0)=='denied');checks+=1
            require(apply(p,4,0)=='new');got=race(lambda:compact(p,4,acknowledged=True),lambda:compact(p,4,acknowledged=True));require(sorted(got)==['compacted','replay']);races+=1
            require(inspect(p)==(4,4,0,0,4));require(apply(p,1,1)=='expired');checks+=1
        for start in [2**53,2**63,MAX-1]:
            p=Path(tmp)/f'b{start}.db';init(p,start);require(apply(p,start+1,0)=='new');require(compact(p,start+1,acknowledged=True)=='compacted');require(apply(p,start+1,0)=='expired');require(inspect(p)==(start+1,start+1,0,0,1));checks+=1
    print(f'{races} concurrent races; {checks} retention and boundary checks passed')
if __name__=='__main__':main()
