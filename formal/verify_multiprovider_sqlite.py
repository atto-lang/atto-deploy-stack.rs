"""Three durable stores and HMAC fixture identities; no real networking or actors."""
import sqlite3, tempfile, hmac, hashlib, subprocess, sys, os
from pathlib import Path
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
MAX=2**63-1
# Public test keys only; production requires protected independent identities.
KEYS={k:hashlib.sha256(('fixture:'+k).encode()).digest() for k in ('authority','p0','p1')}
def sign(who,kind,term,provider='all'):
    return hmac.digest(KEYS[who],f'cluster-A|{kind}|{term}|{provider}'.encode(),'sha256')
@contextmanager
def tx(path):
    db=sqlite3.connect(path,isolation_level=None,timeout=10)
    try:
        db.execute('PRAGMA synchronous=FULL');db.execute('BEGIN IMMEDIATE');yield db;db.commit()
    finally:db.close()
def init(root):
    a=root/'authority.db'; ps=[root/f'p{i}.db' for i in range(2)]
    for path,sql in [(a,"CREATE TABLE authority(active INTEGER,pending INTEGER);INSERT INTO authority VALUES(1,0);CREATE TABLE ack(provider INTEGER PRIMARY KEY,term INTEGER);"),*[(p,f"CREATE TABLE fence(provider INTEGER NOT NULL CHECK(provider IN (0,1)),term INTEGER NOT NULL);INSERT INTO fence VALUES({i},1);") for i,p in enumerate(ps)]]:
        db=sqlite3.connect(path);db.execute('PRAGMA journal_mode=WAL');db.executescript(sql);db.close()
    return a,ps
def prepare(a,expected):
    with tx(a) as db:
        active,pending=db.execute('SELECT * FROM authority').fetchone()
        if active!=expected or active==MAX:return None
        if not pending:
            pending=active+1;db.execute('UPDATE authority SET pending=?',(pending,));db.execute('DELETE FROM ack')
        return pending,sign('authority','prepare',pending)
def install(p,i,t,token):
    if i not in (0,1) or not 1<=t<=MAX or not hmac.compare_digest(token,sign('authority','prepare',t)):return None
    with tx(p) as db:
        rows=db.execute('SELECT provider,term FROM fence').fetchall()
        if len(rows)!=1:return None
        provider,old=rows[0]
        if provider!=i or t not in (old,old+1):return None
        db.execute('UPDATE fence SET term=? WHERE provider=?',(t,provider))
    return sign(f'p{provider}','ack',t,provider)
def ack(a,i,t,token,barrier=None):
    if i not in (0,1) or not hmac.compare_digest(token,sign(f'p{i}','ack',t,i)):return False
    if barrier:barrier.wait(timeout=10)
    with tx(a) as db:
        _,pending=db.execute('SELECT * FROM authority').fetchone()
        if not pending or t!=pending:return False
        db.execute('INSERT INTO ack VALUES(?,?) ON CONFLICT(provider) DO UPDATE SET term=excluded.term',(i,t));return True
def activate(a,t):
    with tx(a) as db:
        active,pending=db.execute('SELECT * FROM authority').fetchone()
        if pending!=t or not pending:return False
        if db.execute('SELECT COUNT(*) FROM ack WHERE term=?',(t,)).fetchone()!=(2,):return False
        db.execute('UPDATE authority SET active=?,pending=0',(t,));db.execute('DELETE FROM ack');return True
def certificate(a):
    with tx(a) as db: active,=db.execute('SELECT active FROM authority').fetchone()
    return active,sign('authority','active',active)
def admit(p,t,token):
    if not hmac.compare_digest(token,sign('authority','active',t)):return False
    with tx(p) as db:return db.execute('SELECT term FROM fence').fetchall()==[(t,)]
def main():
    counts=dict(partial=0,cross_identity=0,concurrent_ack=0,stale=0,second_takeover=0,lost_ack=0,wrong_store=0,wrong_store_restart=0)
    with tempfile.TemporaryDirectory() as d,ThreadPoolExecutor(max_workers=2) as pool:
        for k in range(32):
            root=Path(d)/str(k);root.mkdir();a,p=init(root)
            old=certificate(a);t,token=prepare(a,1);r=install(p[0],0,t,token)
            assert not admit(p[0],*old) and admit(p[1],*old)
            assert not admit(p[0],t,token) and not activate(a,t)
            assert ack(a,0,t,r) and ack(a,0,t,r) and not activate(a,t);counts['partial']+=1
            assert not ack(a,1,t,r) and not ack(a,1,t,b'forged');counts['cross_identity']+=1
            assert install(p[0],1,t,token) is None and install(p[1],0,t,token) is None
            assert install(p[1],2,t,token) is None and not activate(a,t) and admit(p[1],*old)
            counts['wrong_store']+=1
            r1=install(p[1],1,t,token);b=Barrier(2)
            fs=[pool.submit(ack,a,i,t,v,b) for i,v in enumerate((r,r1))]
            assert all(f.result(timeout=20) for f in fs);assert activate(a,t);counts['concurrent_ack']+=1
            new=certificate(a);assert all(admit(x,*new) and not admit(x,*old) for x in p);counts['stale']+=1
            u,token2=prepare(a,t);assert not ack(a,0,t,r)
            for i,x in enumerate(p):assert ack(a,i,u,install(x,i,u,token2))
            assert activate(a,u) and all(not admit(x,*new) and admit(x,*certificate(a)) for x in p);counts['second_takeover']+=1
        for k in range(8):
            root=Path(d)/f'crash{k}';root.mkdir();a,p=init(root);t,token=prepare(a,1)
            r=subprocess.run([sys.executable,__file__,'crash',str(p[0]),str(t),token.hex()],timeout=10)
            assert r.returncode==77 and not activate(a,t)
            assert not admit(p[0],*certificate(a))
            assert install(p[0],1,t,token) is None and not activate(a,t) and admit(p[1],*certificate(a));counts['wrong_store_restart']+=1
            for i,x in enumerate(p):assert ack(a,i,t,install(x,i,t,token))
            assert activate(a,t) and all(admit(x,*certificate(a)) for x in p)
            for x in [a,*p]:
                with tx(x) as db:assert db.execute('PRAGMA integrity_check').fetchone()==('ok',)
            counts['lost_ack']+=1
    print(sqlite3.sqlite_version,counts,'total',sum(counts.values()))
if __name__=='__main__':
    if len(sys.argv)>1:
        assert install(Path(sys.argv[2]),0,int(sys.argv[3]),bytes.fromhex(sys.argv[4]));os._exit(77)
    main()
