"""Independent ballot reference: exhaustive reduced domains and SQLite races/crashes."""
from itertools import product
import sqlite3, tempfile, subprocess, sys, os, concurrent.futures
MAX=(1<<64)-1

def next_ballot(last, floor, node, bits=16, total=64):
    mask=(1<<bits)-1
    if not 0<node<=mask or (last and ((last&mask)!=node or not last>>bits)): return None
    b=max(last,floor); r=b>>bits
    candidate=(r<<bits)|node
    if r==0 or candidate<=b: candidate=((r+1)<<bits)|node
    return candidate if candidate < 1<<total else None

SCHEMA='CREATE TABLE allocator (id INTEGER PRIMARY KEY CHECK(id=1), node INTEGER NOT NULL CHECK(node BETWEEN 1 AND 65535), last BLOB NOT NULL CHECK(length(last)=8)) STRICT'
def connect(path):
    c=sqlite3.connect(path,timeout=5,isolation_level=None);c.execute('PRAGMA journal_mode=WAL');c.execute('PRAGMA synchronous=FULL');return c

def allocate(path,floor=0,crash=None):
    c=connect(path)
    try:
        c.execute('BEGIN IMMEDIATE'); node,last=c.execute('SELECT node,last FROM allocator WHERE id=1').fetchone();last=int.from_bytes(last,'big'); b=next_ballot(last,floor,node)
        if b is None: c.rollback();return None
        c.execute('UPDATE allocator SET last=? WHERE id=1',(b.to_bytes(8,'big'),))
        if crash=='before':os._exit(71)
        c.commit()
        if crash=='after':os._exit(72)
        return b
    finally:c.close()

def main():
    count=0
    for bits,total in [(2,5),(3,7)]:
        for node in range(1,1<<bits):
            valid=[0]+[b for b in range(1<<bits,1<<total) if b&((1<<bits)-1)==node]
            for last,floor in product(valid,range(1<<total)):
                actual=next_ballot(last,floor,node,bits,total)
                expected=next((b for b in valid[1:] if b>max(last,floor)),None)
                assert actual==expected
                count+=1
    print('exhaustive arithmetic cases',count)
    with tempfile.TemporaryDirectory() as d:
        path=d+'/allocator.db';c=connect(path);c.execute(SCHEMA);c.execute('INSERT INTO allocator VALUES (1,7,?)',(bytes(8),));c.close()
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex: ballots=list(ex.map(lambda _:allocate(path),range(256)))
        assert len(set(ballots))==256 and all(b&65535==7 for b in ballots)
        last=max(ballots)
        for mode,ret in [('before',71),('after',72)]:
            expected=next_ballot(last,0,7)
            p=subprocess.run([sys.executable,__file__,path,mode],capture_output=True);assert p.returncode==ret,p.stderr
            c=connect(path);got=int.from_bytes(c.execute('SELECT last FROM allocator').fetchone()[0],'big');c.close()
            assert got==(last if mode=='before' else expected);last=got
        assert allocate(path,MAX) is None
        assert allocate(path)>last
    print('concurrent durable allocations 256/256; crash points 2/2; exhaustion 1/1')
if __name__=='__main__':
    if len(sys.argv)>1: allocate(sys.argv[1],crash=sys.argv[2])
    else: main()
