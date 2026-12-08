import sqlite3, tempfile, pathlib, concurrent.futures, subprocess, sys, os
ID=b'\x01'*16
SCHEMA='''CREATE TABLE ballot_allocator (singleton INTEGER PRIMARY KEY CHECK(singleton=1), domain BLOB NOT NULL CHECK(length(domain)=16 AND domain != zeroblob(16)), proposer INTEGER NOT NULL CHECK(proposer BETWEEN 1 AND 65535), last BLOB NOT NULL CHECK(length(last)=8), bound_value BLOB CHECK(bound_value IS NULL OR (length(bound_value)=32 AND last != zeroblob(8)))) STRICT'''
def enc(b): return b.to_bytes(8,'big')
def connect(p):
 c=sqlite3.connect(p,timeout=5,isolation_level=None); c.execute('PRAGMA journal_mode=WAL'); c.execute('PRAGMA synchronous=FULL'); return c
def init(p):
 with connect(p) as c: c.execute(SCHEMA); c.execute('INSERT INTO ballot_allocator VALUES(1,?,7,?,NULL)',(ID,enc(0)))
def state(c):
 b,v=c.execute('SELECT last,bound_value FROM ballot_allocator').fetchone(); return int.from_bytes(b,'big'),v
def allocate(p):
 c=connect(p)
 try:
  c.execute('BEGIN IMMEDIATE'); b,_=state(c); b=((b>>16)+1)*65536+7; c.execute('UPDATE ballot_allocator SET last=?,bound_value=NULL WHERE singleton=1',(enc(b),)); c.commit(); return b
 finally: c.close()
def bind(p,b,v,crash=None):
 c=connect(p)
 try:
  c.execute('BEGIN IMMEDIATE'); last,old=state(c)
  if b==0 or b!=last: c.rollback(); return 'stale'
  if old is not None and old!=v: c.rollback(); return 'conflict'
  if old is None: assert c.execute('UPDATE ballot_allocator SET bound_value=? WHERE singleton=1 AND domain=? AND proposer=7 AND last=? AND bound_value IS NULL',(v,ID,enc(b))).rowcount==1
  if crash=='before': os._exit(71)
  c.commit()
  if crash=='after': os._exit(72)
  return 'ok'
 finally: c.close()
def get(p):
 c=connect(p)
 try:return state(c)
 finally:c.close()
def main():
 with tempfile.TemporaryDirectory() as d:
  p=pathlib.Path(d)/'test.db';init(p);a=b'a'*32;z=b'z'*32
  count=0
  for last in [0,65543,131079,2**63+7,2**64-65529]:
   for old in ([None] if not last else [None,a,z]):
    for b in [0,65543,131079,2**63+7,2**64-65529,2**64-1]:
     for v in [a,z]:
      c=connect(p);c.execute('UPDATE ballot_allocator SET last=?,bound_value=?',(enc(last),old));c.close()
      want='stale' if not b or b!=last else 'conflict' if old is not None and old!=v else 'ok'
      assert bind(p,b,v)==want;assert get(p)==(last,v if want=='ok' else old);count+=1
  for i in range(64):
   p=pathlib.Path(d)/f'r{i}.db';init(p);b=allocate(p)
   with concurrent.futures.ThreadPoolExecutor(2) as ex: rs=list(ex.map(lambda v:bind(p,b,v),[a,z]))
   assert sorted(rs)==['conflict','ok']; old=get(p)[1];assert bind(p,b,old)=='ok';new=allocate(p);assert bind(p,b,a)=='stale';assert bind(p,new,z)=='ok'
  for i in range(64):
   p=pathlib.Path(d)/f's{i}.db';init(p);b=allocate(p)
   with concurrent.futures.ThreadPoolExecutor(2) as ex:
    f=ex.submit(bind,p,b,a);g=ex.submit(allocate,p);r=f.result();new=g.result()
   assert r in ['ok','stale'];assert get(p)==(new,None);assert bind(p,b,z)=='stale';assert bind(p,new,z)=='ok'
  for mode,ret in [('before',71),('after',72)]:
   p=pathlib.Path(d)/f'{mode}.db';init(p);b=allocate(p)
   r=subprocess.run([sys.executable,__file__,str(p),str(b),mode]);assert r.returncode==ret;assert get(p)==(b,None if mode=='before' else a)
   assert bind(p,b,z)==('ok' if mode=='before' else 'conflict')
  print({'sqlite':sqlite3.sqlite_version,'differential':count,'conflicting_bind_races':64,'supersession_races':64,'subprocess_crashes':2})
if __name__=='__main__':
 if len(sys.argv)>1:bind(sys.argv[1],int(sys.argv[2]),b'a'*32,sys.argv[3])
 else:main()
