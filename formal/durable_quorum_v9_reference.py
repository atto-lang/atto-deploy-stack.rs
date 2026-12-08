"""Independent Python/SQLite reference; not native Rust qualification."""
import concurrent.futures
import itertools
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile

SQL = (Path(__file__).resolve().parents[1] / "crates/atto-control-plane/src/quorum_schema.sql").read_text()
ID = bytes([1]) * 16
DOMAIN = bytes([9]) * 16
ROSTER = bytes([7]) * 32
MAX = 2**64 - 1
def enc(n):
    return n.to_bytes(8, "big")
def dec(b):
    return int.from_bytes(b, "big")
def connect(p):
    db = sqlite3.connect(Path(p).resolve().as_uri()+"?mode=rw", uri=True, isolation_level=None, timeout=5)
    assert db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
    db.execute("PRAGMA synchronous=FULL")
    return db
def init(p):
    Path(p).touch(exist_ok=False)
    db = connect(p)
    db.executescript(SQL)
    db.execute("INSERT INTO quorum_acceptor VALUES (1,?,?,?,?,NULL,NULL)", (ID,DOMAIN,ROSTER,enc(0)))
    db.close()
def read(db):
    i,d,r,p,b,v = db.execute("SELECT identity,domain,roster,promised,accepted_ballot,accepted_value FROM quorum_acceptor WHERE singleton=1").fetchone()
    assert (i,d,r) == (ID,DOMAIN,ROSTER)
    return dec(p), None if b is None else (dec(b),v[0])
def expected(s,b,v):
    p,a = s
    if b == 0: return "zero",s
    if b < p: return "stale",s
    if v is None: return "ok",(b,a)
    if a is not None and a[0] == b and a[1] != v: return "conflict",s
    return "ok",(b,(b,v))
def update(db,p,a):
    db.execute("UPDATE quorum_acceptor SET promised=?,accepted_ballot=?,accepted_value=? WHERE singleton=1 AND identity=? AND domain=? AND roster=?",
        (enc(p),None if a is None else enc(a[0]),None if a is None else bytes([a[1]])*32,ID,DOMAIN,ROSTER))
def apply(db,b,v,crash=None):
    db.execute("BEGIN IMMEDIATE")
    p,a = read(db)
    if b == 0 or b < p or (v is not None and a is not None and a[0] == b and a[1] != v):
        db.execute("ROLLBACK")
        return "zero" if b == 0 else "stale" if b < p else "conflict"
    if v is not None: a = (b,v)
    if crash == "before_update": os._exit(81)
    update(db,b,a)
    if crash == "before_commit": os._exit(82)
    db.execute("COMMIT")
    if crash == "after_commit": os._exit(83)
    return "ok"
def main():
    with tempfile.TemporaryDirectory() as d:
        p = Path(d)/"a.db"
        init(p)
        db = connect(p)
        vals = [0,1,2,3,2**63-1,2**63,MAX]
        states = [(p,None) for p in vals]+[(p,(b,v)) for p in vals for b in vals if 0<b<=p for v in [1,2]]
        count = 0
        for s,b,v in itertools.product(states,vals,[None,1,2]):
            update(db,*s)
            want,after = expected(s,b,v)
            got = apply(db,b,v)
            assert (got,read(db)) == (want,after)
            count += 1
        db.close()
        for j in range(64):
            path = Path(d)/f"r{j}.db"
            init(path)
            def attempt(v):
                c = connect(path)
                try: return apply(c,4,v)
                finally: c.close()
            with concurrent.futures.ThreadPoolExecutor(2) as ex:
                results = list(ex.map(attempt,[1,2]))
            assert sorted(results) == ["conflict","ok"]
            c = connect(path)
            assert read(c)[0] == 4
            c.close()
        for mode,ret,wanted in [("before_update",81,(1,(1,1))),("before_commit",82,(1,(1,1))),("after_commit",83,(2,(2,2)))]:
            path = Path(d)/f"{mode}.db"
            init(path)
            c = connect(path)
            apply(c,1,1)
            c.close()
            result = subprocess.run([sys.executable,__file__,str(path),mode])
            assert result.returncode == ret
            c = connect(path)
            assert read(c) == wanted
            c.close()
        print(dict(sqlite_version=sqlite3.sqlite_version, states=len(states), differential_transitions=count, races=64, crashes=3))
if __name__ == "__main__":
    if len(sys.argv)>1:
        db = connect(sys.argv[1])
        apply(db,2,2,sys.argv[2])
        sys.exit(0)
    main()
