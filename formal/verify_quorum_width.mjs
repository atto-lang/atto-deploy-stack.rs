import {readFileSync} from 'node:fs';
import assert from 'node:assert/strict';
const {instance:{exports:x}}=await WebAssembly.instantiate(readFileSync(process.argv[2]));
const H=1n<<63n, M=(1n<<64n)-1n, nums=[0n,1n,2n,H-1n,H,H+1n,M-1n,M];
let cases=0,counts=[0,0,0,0,0],signedMutant=0;
for(const p of nums)for(const a of nums)for(const v of [0,1,2])for(const b of nums)for(const w of [1,2])for(const op of [0,1]){
 const valid=(a===0n)===(v===0)&&a<=p;
 const code=!valid?4:b===0n?1:b<p?2:op===1&&a===b&&v!==w?3:0;
 const expected=[code,code===0?b:p,code===0&&op===1?b:a,code===0&&op===1?w:v];
 const args=[p,a,v,b,w,op];
 const actual=[x.decision(...args),BigInt.asUintN(64,x.next_p(...args)),BigInt.asUintN(64,x.next_a(...args)),x.next_v(...args)];
 assert.deepEqual(actual,expected);
 const mut=!valid?4:b===0n?1:BigInt.asIntN(64,b)<BigInt.asIntN(64,p)?2:op===1&&a===b&&v!==w?3:0;
 signedMutant+=Number(mut!==code);cases++;counts[code]++;
}
assert.ok(signedMutant);console.log(JSON.stringify({cases,counts,signedMutant}));
