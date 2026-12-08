import {readFileSync} from 'node:fs';
import assert from 'node:assert/strict';
const {instance} = await WebAssembly.instantiate(readFileSync(process.argv[2]));
const max = 9223372036854775807n;
let cases=0, counts=[0,0,0,0];
for(const exists of [0,1])for(const exact of [0,1])
for(const boot of [0n,1n,2n])for(const request of [0n,1n,2n])
for(const gen of [0n,1n,2n,max-1n,max])for(const expected of [0n,1n,2n,max-1n,max])
for(const replicas of [0,1,100000,100001])for(const commit of [0,1]){
  const valid = boot>0n && boot===request && gen>0n && gen<max && gen===expected && replicas>=1 && replicas<=100000 && commit===1;
  const want=exists ? (exact ? 2 : 3) : Number(valid);
  const actual=instance.exports.admit(exists,exact,boot,request,gen,expected,replicas,commit);
  assert.equal(actual,want);counts[actual]++;cases++;
}
console.log(JSON.stringify({cases,rejected:counts[0],published:counts[1],replayed:counts[2],conflicts:counts[3]}));
