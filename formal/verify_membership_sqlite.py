"""Durable union barrier with boot-specific HMAC test identities; no network or live actors."""
import hashlib,hmac,json,sqlite3,tempfile,subprocess,sys,os
from pathlib import Path
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
OLD=(0,1); NEW=(0,2); UNION=(0,1,2)
# 1 and 2 represent different boots of the same logical provider.
KEYS={i:hashlib.sha256(f'public-fixture-{i}'.encode()).digest() for i in (-1,*UNION)}
MANIFEST=hashlib.sha256(json.dumps([OLD,NEW],separators=(',',':')).encode()).hexdigest()
def sign(i,kind,term,revision,recipient,manifest):
    return hmac.digest(KEYS[i],json.dumps(['cluster-fixture',kind,term,revision,recipient,manifest],separators=(',',':')).encode(),'sha256')
@contextmanager
def tx(path):
    db=sqlite3.connect(path,isolation_level=None,timeout=10)
    try:
        db.execute('PRAGMA synchronous=FULL');db.execute('BEGIN IMMEDIATE');yield db;db.commit()
    finally:db.close()
def init(root):
    a=root/'authority.db'; ps=[root/f'p{i}.db' for i in UNION]
    for path in [a,*ps]:
        db=sqlite3.connect(path);db.execute('PRAGMA journal_mode=WAL');db.close()
    with tx(a) as db:
        db.executescript('CREATE TABLE phase(p INTEGER);INSERT INTO phase VALUES(0);CREATE TABLE ack(boot INTEGER PRIMARY KEY);')
    for i,p in enumerate(ps):
        with tx(p) as db:
            db.execute('CREATE TABLE fence(boot INTEGER, term INTEGER)');db.execute('INSERT INTO fence VALUES(?,?)',(i,1 if i in OLD else 0))
    return a,ps
def prepare(a):
    with tx(a) as db:
        db.execute('UPDATE phase SET p=1 WHERE p=0')
        return db.execute('SELECT p FROM phase').fetchone()==(1,)
def install(p,i,token):
    if not hmac.compare_digest(token,sign(-1,'prepare',2,2,i,MANIFEST)):return None
    with tx(p) as db:
        boot,term=db.execute('SELECT * FROM fence').fetchone()
        if boot!=i:return None
        db.execute('UPDATE fence SET term=2')
    return sign(i,'ack',2,2,i,MANIFEST)
def ack(a,i,token,barrier=None):
    if i not in UNION or not hmac.compare_digest(token,sign(i,'ack',2,2,i,MANIFEST)):return False
    if barrier:barrier.wait(timeout=10)
    with tx(a) as db:
        if db.execute('SELECT p FROM phase').fetchone()!=(1,):return False
        db.execute('INSERT OR IGNORE INTO ack VALUES(?)',(i,));return True
def activate(a):
    with tx(a) as db:
        if db.execute('SELECT p FROM phase').fetchone()!=(1,):return False
        if tuple(r[0] for r in db.execute('SELECT boot FROM ack ORDER BY boot'))!=UNION:return False
        db.execute('UPDATE phase SET p=2');return True
def certificate(a,i):
    with tx(a) as db:p,=db.execute('SELECT p FROM phase').fetchone()
    t=2 if p==2 else 1
    if i not in (NEW if t==2 else OLD):return None
    return t,sign(-1,'active',t,t,i,MANIFEST if t==2 else 'old')
def admit(p,i,cert):
    if cert is None:return False
    t,token=cert
    if i not in (OLD if t==1 else NEW) or t not in (1,2):return False
    if not hmac.compare_digest(token,sign(-1,'active',t,t,i,MANIFEST if t==2 else 'old')):return False
    with tx(p) as db:return db.execute('SELECT * FROM fence').fetchone()==(i,t)
def main():
    counts=dict(union=0,identity=0,concurrency=0,removed=0,crash=0)
    with tempfile.TemporaryDirectory() as tmp,ThreadPoolExecutor(max_workers=3) as pool:
        for n in range(24):
            root=Path(tmp)/str(n);root.mkdir();a,p=init(root)
            old=[certificate(a,i) for i in UNION];assert prepare(a)
            tickets=[sign(-1,'prepare',2,2,i,MANIFEST) for i in UNION]
            tokens=[None]*3
            for i in NEW:tokens[i]=install(p[i],i,tickets[i]);assert ack(a,i,tokens[i])
            assert not activate(a) and admit(p[1],1,old[1]);counts['union']+=1
            assert not ack(a,1,tokens[2]);assert not ack(a,2,sign(2,'ack',2,1,2,MANIFEST));assert not ack(a,2,sign(2,'ack',2,2,2,'other'))
            assert not install(p[1],1,tickets[2]);counts['identity']+=1
            tokens[1]=install(p[1],1,tickets[1]);b=Barrier(3)
            fs=[pool.submit(ack,a,i,tokens[i],b) for i in UNION];assert all(f.result(timeout=20) for f in fs)
            assert activate(a);counts['concurrency']+=1
            assert all(not admit(p[i],i,old[i]) for i in OLD)
            assert all(admit(p[i],i,certificate(a,i)) for i in NEW)
            assert certificate(a,1) is None and not admit(p[1],1,certificate(a,2));counts['removed']+=1
        for n in range(8):
            root=Path(tmp)/f'crash{n}';root.mkdir();a,p=init(root);assert prepare(a)
            r=subprocess.run([sys.executable,__file__,'crash',str(p[1])],timeout=10);assert r.returncode==77
            assert not activate(a) and not admit(p[1],1,certificate(a,1))
            for i in UNION:assert ack(a,i,install(p[i],i,sign(-1,'prepare',2,2,i,MANIFEST)))
            assert activate(a)
            for f in [a,*p]:
                with tx(f) as db:assert db.execute('PRAGMA integrity_check').fetchone()==('ok',)
            counts['crash']+=1
    print('SQLite',sqlite3.sqlite_version,counts,'total',sum(counts.values()))
if __name__=='__main__':
    if len(sys.argv)>1:
        assert install(Path(sys.argv[2]),1,sign(-1,'prepare',2,2,1,MANIFEST));os._exit(77)
    main()
