"""Independent synthetic Ed25519 phase-two reference; not native Rust qualification."""
import hashlib, json, subprocess
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.exceptions import InvalidSignature

keys = {i: Ed25519PrivateKey.from_private_bytes(bytes([i])*32) for i in (1,2,3,20,21)}
pub = lambda i: keys[i].public_key().public_bytes_raw()
domain = bytes([9])*16
roster = hashlib.sha256(b'atto.quorum.membership.v3\0'+domain+b'\0\3'+b''.join(bytes([i])*16+pub(i) for i in (1,2,3))+b'\0\2'+b''.join(i.to_bytes(2,'big')+pub(19+i) for i in (1,2))).digest()
AT = b'atto.quorum.accept-request.v1\0'
RT = b'atto.quorum.accept-receipt.v1\0'
checks=[]
fixtures=[]
def check(i,msg,sig,want):
    try: keys[i].public_key().verify(sig,msg); got=True
    except InvalidSignature: got=False
    assert got == want
    checks.append([pub(i).hex(),msg.hex(),sig.hex(),want])
def test(i,msg):
    sig=keys[i].sign(msg)
    fixtures.append([bytes([i]*32).hex(),msg.hex(),sig.hex()])
    check(i,msg,sig,True)
    for j in range(len(msg)):
        bad=bytearray(msg);bad[j]^=1;check(i,bytes(bad),sig,False)
    for j in range(64):
        bad=bytearray(sig);bad[j]^=1;check(i,msg,bytes(bad),False)
    for other in keys:
        if other!=i:check(other,msg,sig,False)
    check(i,b'wrong-protocol\0'+msg,sig,False)
for b in (65537,65538,2**63+1,2**64-65534):
    for value in (bytes(32),bytes([255])*32):
        tail=b.to_bytes(8,'big')+value
        test(19+(b&65535),AT+roster+domain+tail)
        for i in (1,2,3):test(i,RT+roster+domain+bytes([i])*16+tail)
node=r'''
const c=require('node:crypto'),fs=require('node:fs'),a=require('node:assert/strict');
const {checks,fixtures}=JSON.parse(fs.readFileSync(0,'utf8')); const buf=x=>Buffer.from(x,'hex'), cache=new Map();
for(const [p,m,s,w] of checks){if(!cache.has(p))cache.set(p,c.createPublicKey({key:Buffer.concat([buf('302a300506032b6570032100'),buf(p)]),format:'der',type:'spki'}));a.equal(c.verify(null,buf(m),cache.get(p),buf(s)),w);}
for(const [seed,m,s] of fixtures){const k=c.createPrivateKey({key:Buffer.concat([buf('302e020100300506032b657004220420'),buf(seed)]),format:'der',type:'pkcs8'});a.equal(c.sign(null,buf(m),k).toString('hex'),s);}
console.log(JSON.stringify({node_checks:checks.length,matching_signatures:fixtures.length}));
'''
r=subprocess.run(['node','-e',node],input=json.dumps(dict(checks=checks,fixtures=fixtures)),text=True,capture_output=True,check=True)
print(json.dumps(dict(python_checks=len(checks),positive=len(fixtures),negative=len(checks)-len(fixtures),**json.loads(r.stdout))))
