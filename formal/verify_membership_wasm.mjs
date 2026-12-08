import {readFileSync} from 'node:fs';
import assert from 'node:assert/strict';
const {instance}=await WebAssembly.instantiate(readFileSync(process.argv[2]));
const step=instance.exports.step;
let cases=0;
const states=new Set();
for(const row of readFileSync(process.argv[3],'utf8').trim().split('\n')){
 const [s,op,i,t,a,expected]=JSON.parse(row);
 assert.equal(step(s,op,i,t,a),expected);
 states.add(s);cases++;
}
assert.equal(states.size,29);
assert.equal(cases,1740);
let malformed=0;
const invalid=[-2147483648,-1,2147483647];
for(const s of states){
 for(const x of [...invalid,5]){assert.equal(step(s,x,0,2,1),s);malformed++;}
 for(const x of [...invalid,3,15,16,31,32]){assert.equal(step(s,4,x,2,1),s);malformed++;}
 for(const x of [...invalid,0,3]){assert.equal(step(s,4,0,x,1),s);malformed++;}
 for(const x of [...invalid,0,2]){assert.equal(step(s,4,0,2,x),s);malformed++;}
}
for(let s=0;s<4096;s++)if(!states.has(s)){assert.equal(step(s,4,0,2,1),0);malformed++;}
for(const s of invalid){assert.equal(step(s,4,0,2,1),0);malformed++;}
console.log(`Wasm transition comparisons=${cases}, malformed controls=${malformed}, mismatches=0`);
