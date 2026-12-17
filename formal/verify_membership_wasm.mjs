import {readFileSync} from 'node:fs';
import assert from 'node:assert/strict';
const {instance}=await WebAssembly.instantiate(readFileSync(process.argv[2]));
let cases=0;
for(const row of readFileSync(process.argv[3],'utf8').trim().split('\n')){
 const [s,op,i,t,a,expected]=JSON.parse(row);
 assert.equal(instance.exports.step(s,op,i,t,a),expected);
 cases++;
}
console.log(`Wasm transition comparisons=${cases}, mismatches=0`);
