"""Independent synthetic Ed25519 request reference; not native Rust or Atto guest qualification."""
import hashlib
import json
import subprocess
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.exceptions import InvalidSignature

D = bytes([9])*16
ids = [1,2,3,4,7,8,65535]
key = lambda i: Ed25519PrivateKey.from_private_bytes(bytes([i])*32)
public = lambda k: k.public_key().public_bytes_raw()
members = [(bytes([i])*16,public(key(i))) for i in (1,2,3)]
proposers = {p:key(20+i) for i,p in enumerate(ids)}
def commitment(domain, members, props):
    return hashlib.sha256(b'atto.quorum.membership.v3\0'+domain+len(members).to_bytes(2,'big')+b''.join(i+k for i,k in sorted(members))+len(props).to_bytes(2,'big')+b''.join(i.to_bytes(2,'big')+k for i,k in sorted(props))).digest()
def request(d,r,b):
    return b'atto.quorum.prepare-request.v1\0'+r+d+b.to_bytes(8,'big')
props = [(p,public(k)) for p,k in proposers.items()]
R = commitment(D,members,props)
assert R == commitment(D,list(reversed(members)),list(reversed(props)))
assert R != commitment(D,members,props[:-1])
assert R != commitment(D,members,props[:-1]+[(65535,public(key(99)))])
assert R != commitment(bytes([8])*16,members,props)
tests=[]
fixtures=[]
def check(k,m,s,want):
    try:
        k.public_key().verify(s,m); actual=True
    except InvalidSignature:
        actual=False
    assert actual == want
    tests.append([public(k).hex(),m.hex(),s.hex(),want])
for p,k in proposers.items():
    for round in (1,2,2**47,2**48-1):
        b=(round<<16)|p; m=request(D,R,b); s=k.sign(m)
        check(k,m,s,True)
        fixtures.append([bytes([20+ids.index(p)]) .hex()*32,m.hex(),s.hex()])
        for i in range(len(m)):
            bad=bytearray(m);bad[i]^=1;check(k,bytes(bad),s,False)
        for i in range(64):
            bad=bytearray(s);bad[i]^=1;check(k,m,bytes(bad),False)
        for q,other in proposers.items():
            if q!=p: check(other,m,s,False)
        for i in (1,2,3): check(key(i),m,s,False)
        check(k,b'atto.quorum.prepare.v2\0'+m[len(b'atto.quorum.prepare-request.v1\0'):],s,False)
node=r'''const fs=require('node:fs'),c=require('node:crypto'),a=require('node:assert/strict');
const {tests,fixtures}=JSON.parse(fs.readFileSync(0,'utf8'));
const buf=x=>Buffer.from(x,'hex'); const cache=new Map();
for(const [p,m,s,w] of tests){if(!cache.has(p))cache.set(p,c.createPublicKey({key:Buffer.concat([buf('302a300506032b6570032100'),buf(p)]),format:'der',type:'spki'}));a.equal(c.verify(null,buf(m),cache.get(p),buf(s)),w);}
for(const [seed,m,s] of fixtures){const k=c.createPrivateKey({key:Buffer.concat([buf('302e020100300506032b657004220420'),buf(seed)]),format:'der',type:'pkcs8'});a.equal(c.sign(null,buf(m),k).toString('hex'),s);}
console.log(JSON.stringify({node_verifications:tests.length,node_signatures:fixtures.length}));'''
r=subprocess.run(['node','-e',node],input=json.dumps(dict(tests=tests,fixtures=fixtures)),text=True,capture_output=True,check=True)
print(json.dumps(dict(python_verifications=len(tests),valid=len(fixtures),negative=len(tests)-len(fixtures),roster=R.hex(),first_signature=fixtures[0][2],**json.loads(r.stdout))))
