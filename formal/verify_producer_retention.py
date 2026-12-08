"""Independent fixed-membership retention reference; no physical actor effects."""
import hashlib,hmac,sqlite3,tempfile,threading
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
MAX=2**64-1
SCOPE=b'fixture-cluster/tenant/slot/boot'
KEYS={i:hashlib.sha256(b'public-test-key'+bytes([i])).digest() for i in (1,2)}
def enc(n): return n.to_bytes(8,'big')
def dec(n): return int.from_bytes(n,'big')
def require(x):
    if not x: raise RuntimeError('retention invariant')
@contextmanager
def tx(p):
    db=sqlite3.connect(p,timeout=10,isolation_level=None)
    try:
        db.execute('PRAGMA synchronous=FULL');db.execute('BEGIN IMMEDIATE')
        yield db;db.commit()
    finally:db.close()
def init(p,start=0):
    with sqlite3.connect(p) as db:
        db.execute('PRAGMA journal_mode=WAL')
        db.executescript('CREATE TABLE state(high BLOB,floor BLOB,live INTEGER); CREATE TABLE producer(id INTEGER PRIMARY KEY,watermark BLOB); CREATE TABLE receipt(epoch BLOB PRIMARY KEY,producer INTEGER,live INTEGER); CREATE TABLE audit(epoch BLOB PRIMARY KEY);')
        db.execute('INSERT INTO state VALUES(?,?,0)',(enc(start),enc(start)))
        db.executemany('INSERT INTO producer VALUES(?,?)',[(i,enc(start)) for i in KEYS])
def token(i,n,scope=SCOPE):
    return hmac.digest(KEYS[i],b'retire-ack-v1\0'+scope+b'\0'+bytes([i])+enc(n),'sha256')
def ack(p,i,n,t):
    if i not in KEYS or not 0<=n<=MAX or not hmac.compare_digest(t,token(i,n)):return 'denied'
    with tx(p) as db:
        high,=db.execute('SELECT high FROM state').fetchone();old,=db.execute('SELECT watermark FROM producer WHERE id=?',(i,)).fetchone()
        if n>dec(high) or n<dec(old):return 'denied'
        if n==dec(old):return 'replay'
        db.execute('UPDATE producer SET watermark=? WHERE id=?',(enc(n),i));return 'advanced'
def apply(p,i,n,live,authenticated=True):
    if not authenticated or i not in KEYS or not 0<n<=MAX or live not in (0,1):return 'denied'
    with tx(p) as db:
        h,f,_=db.execute('SELECT * FROM state').fetchone();w,=db.execute('SELECT watermark FROM producer WHERE id=?',(i,)).fetchone()
        if n<=max(dec(f),dec(w)):return 'expired'
        row=db.execute('SELECT producer,live FROM receipt WHERE epoch=?',(enc(n),)).fetchone()
        if row is not None:return 'replay' if row==(i,live) else 'denied'
        if n!=dec(h)+1:return 'denied'
        db.execute('UPDATE state SET high=?,live=?',(enc(n),live));db.execute('INSERT INTO receipt VALUES(?,?,?)',(enc(n),i,live));db.execute('INSERT INTO audit VALUES(?)',(enc(n),));return 'new'
def compact(p,n,authenticated=True,fail=False):
    if not authenticated or not 0<=n<=MAX:return 'denied'
    with tx(p) as db:
        h,f,live=db.execute('SELECT * FROM state').fetchone()
        if n==dec(f):return 'replay'
        if n!=dec(h) or live or db.execute('SELECT count(*) FROM producer WHERE watermark<?',(enc(n),)).fetchone()[0]:return 'denied'
        db.execute('UPDATE state SET floor=?',(enc(n),));db.execute('DELETE FROM receipt WHERE epoch<=?',(enc(n),))
        if fail:db.rollback();return 'fault'
        return 'compacted'
def inspect(p):
    with tx(p) as db:
        h,f,l=db.execute('SELECT * FROM state').fetchone()
        return dec(h),dec(f),l,db.execute('SELECT count(*) FROM receipt').fetchone()[0],db.execute('SELECT count(*) FROM audit').fetchone()[0]
def race(*fs):
    b=threading.Barrier(len(fs))
    def run(f):b.wait(timeout=10);return f()
    with ThreadPoolExecutor(max_workers=len(fs)) as pool:return list(pool.map(run,fs))
def main():
    races=checks=0
    with tempfile.TemporaryDirectory() as t:
        for j in range(24):
            p=Path(t)/str(j);init(p)
            require(apply(p,1,1,1)=='new' and apply(p,2,2,0)=='new')
            require(ack(p,1,2,token(1,2))=='advanced');require(compact(p,2)=='denied');checks+=1
            require(ack(p,2,2,token(1,2))=='denied');require(ack(p,2,2,token(2,2,b'other-scope'))=='denied');checks+=1
            require(ack(p,2,3,token(2,3))=='denied');require(ack(p,1,1,token(1,1))=='denied');checks+=1
            got=race(lambda:ack(p,2,2,token(2,2)),lambda:compact(p,2));require(got[0]=='advanced' and got[1] in ('denied','compacted'));races+=1
            if got[1]=='denied':
                before=inspect(p);require(compact(p,2,fail=True)=='fault' and inspect(p)==before);require(compact(p,2)=='compacted')
            require(inspect(p)==(2,2,0,0,2));checks+=1
            got=race(lambda:apply(p,1,1,1),lambda:apply(p,2,3,1));require(got==['expired','new']);races+=1
            require(ack(p,1,3,token(1,3))=='advanced' and ack(p,2,3,token(2,3))=='advanced');require(compact(p,3)=='denied');checks+=1
            require(apply(p,1,4,0)=='new');require(ack(p,1,4,token(1,4))=='advanced');require(ack(p,2,4,token(2,4))=='advanced')
            before=inspect(p);require(compact(p,4,fail=True)=='fault' and inspect(p)==before);checks+=1
            got=race(lambda:compact(p,4),lambda:compact(p,4));require(sorted(got)==['compacted','replay']);races+=1
            require(inspect(p)==(4,4,0,0,4));require(apply(p,2,2,0)=='expired');checks+=1
        for start in [2**53,2**63,MAX-1]:
            p=Path(t)/str(start);init(p,start);n=start+1
            require(apply(p,1,n,0)=='new');require(ack(p,1,n,token(1,n))=='advanced');require(ack(p,2,n,token(2,n))=='advanced');require(compact(p,n)=='compacted');require(inspect(p)==(n,n,0,0,1));checks+=1
    print(f'{races} concurrent races; {checks} grouped boundary and security checks passed')
if __name__=='__main__':main()
