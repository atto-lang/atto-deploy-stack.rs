import fs from 'node:fs';
import assert from 'node:assert/strict';
const {instance:{exports:e}}=await WebAssembly.instantiate(fs.readFileSync(process.argv[2]));
const buf=new Uint8Array(e.memory.buffer,e.input(),174);
function oracle(x){
 if(x.length<5||x.length>173||x.subarray(0,4).toString()!=='ATQ1')return false;
 let k=x[4],off=5;
 function get(n){if(off+n>x.length)throw Error();const y=x.subarray(off,off+n);off+=n;return y;}
 function id(){if(!get(16).some(Boolean))throw Error();}
 function ballot(){const b=get(8).readBigUInt64BE();if(b<65537n||b%65536n===0n)throw Error();return b;}
 try{id();if(k===1){get(32);ballot();}else if(k===2){id();let b=ballot(),f=get(1)[0];if(f===1){if(ballot()>b)throw Error();get(32);}else if(f!==0)throw Error();}else if(k===3){get(32);ballot();get(32);}else if(k===4){get(32);id();ballot();get(32);}else return false;get(64);return off===x.length;}catch{return false;}
}
let cases=0,admitted=0;
function check(x){buf.fill(0);buf.set(x);const want=oracle(x);assert.equal(Boolean(e.decode(x.length)),want);cases++;admitted+=+want;}
function frame(k,b,f){const n=k===1?125:k===2?110+40*f:k===3?157:173,x=Buffer.alloc(n,3);x.write('ATQ1');x[4]=k;x.writeBigUInt64BE(b,k===2?37:k===4?69:53);if(k===2){x[45]=f;if(f)x.writeBigUInt64BE(65537n,46);}return x;}
let seed=42;function rnd(){seed=(Math.imul(seed,1664525)+1013904223)>>>0;return seed;}
for(const [k,f] of [[1,0],[2,0],[2,1],[3,0],[4,0]])for(const b of [65537n,131073n,2n**63n+1n,2n**64n-1n]){const x=frame(k,b,f);check(x);for(let n=0;n<x.length;n++)check(x.subarray(0,n));check(Buffer.concat([x,Buffer.from([0])]));for(let i=0;i<1000;i++){const y=Buffer.from(x);y[rnd()%y.length]=rnd()>>>24;check(y);}}
for(let i=0;i<10000;i++){const x=Buffer.alloc(rnd()%174);for(let j=0;j<x.length;j++)x[j]=rnd()>>>24;check(x);}
console.log(JSON.stringify({cases,admitted,rejected:cases-admitted}));
