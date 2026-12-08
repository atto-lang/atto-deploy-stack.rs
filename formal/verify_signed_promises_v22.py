"""Synthetic cross-language Ed25519 reference; no production keys or Rust execution."""
import hashlib
import json
import subprocess
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from cryptography.exceptions import InvalidSignature

D = bytes([9])*16
KEYS = {i: Ed25519PrivateKey.from_private_bytes(bytes([i])*32) for i in range(1,5)}
PUB = {i: k.public_key().public_bytes_raw() for i,k in KEYS.items()}
def commitment(domain, ids):
    assert len(set(ids)) == len(ids)
    return hashlib.sha256(b'atto.quorum.membership.v2\0'+domain+len(ids).to_bytes(2,'big')+b''.join(bytes([i])*16+PUB[i] for i in sorted(ids))).digest()
def transcript(domain, roster, i, b, a):
    return b'atto.quorum.prepare.v2\0'+roster+domain+bytes([i])*16+b.to_bytes(8,'big')+(b'\0' if a is None else b'\1'+a[0].to_bytes(8,'big')+a[1])
def valid(key, msg, sig):
    try:
        Ed25519PublicKey.from_public_bytes(key).verify(sig,msg)
        return True
    except InvalidSignature:
        return False
def main():
    r = commitment(D,[1,2,3]); assert r == commitment(D,[3,1,2]); assert r != commitment(D,[1,2,4]); assert r != commitment(bytes([8])*16,[1,2,3])
    tests=[]
    def check(key,msg,sig,want):
        assert valid(key,msg,sig) == want
        tests.append([key.hex(),msg.hex(),sig.hex(),want])
    fixtures=[]
    for i in (1,2,3):
        for b in (65537,131073,2**63+1,2**64-1):
            for a in (None,(65537,bytes(32)),(65537,bytes([255])*32)):
                msg=transcript(D,r,i,b,a); sig=KEYS[i].sign(msg)
                fixtures.append([bytes([i]*32).hex(),msg.hex(),sig.hex()])
                check(PUB[i],msg,sig,True)
                for j in range(len(msg)):
                    bad=bytearray(msg);bad[j]^=1;check(PUB[i],bytes(bad),sig,False)
                for j in range(len(sig)):
                    bad=bytearray(sig);bad[j]^=1;check(PUB[i],msg,bytes(bad),False)
                for other in (1,2,3,4):
                    if other!=i:check(PUB[other],msg,sig,False)
                check(PUB[i],transcript(D,commitment(D,[1,2,4]),i,b,a),sig,False)
                check(PUB[i],transcript(bytes([8])*16,r,i,b,a),sig,False)
    node=r'''
const fs=require('node:fs'),c=require('node:crypto'),a=require('node:assert/strict');
const {tests,fixtures}=JSON.parse(fs.readFileSync(0,'utf8'));
const buf=x=>Buffer.from(x,'hex');
const publicKey=x=>c.createPublicKey({key:Buffer.concat([buf('302a300506032b6570032100'),buf(x)]),format:'der',type:'spki'});
const cache=new Map();
for(const [p,m,s,w] of tests){if(!cache.has(p))cache.set(p,publicKey(p));a.equal(c.verify(null,buf(m),cache.get(p),buf(s)),w);}
for(const [seed,m,s] of fixtures){const k=c.createPrivateKey({key:Buffer.concat([buf('302e020100300506032b657004220420'),buf(seed)]),format:'der',type:'pkcs8'});a.equal(c.sign(null,buf(m),k).toString('hex'),s);}
console.log(JSON.stringify({node_verifications:tests.length,node_signatures:fixtures.length}));
'''
    result=subprocess.run(['node','-e',node],input=json.dumps(dict(tests=tests,fixtures=fixtures)),text=True,capture_output=True,check=True)
    print(json.dumps(dict(python_verifications=len(tests),positive=len(fixtures),negative=len(tests)-len(fixtures),roster=r.hex(),first_signature=fixtures[0][2],**json.loads(result.stdout))))
if __name__=='__main__': main()
