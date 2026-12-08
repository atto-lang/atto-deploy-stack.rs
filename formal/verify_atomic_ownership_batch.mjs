// Abstract two-allocation batch transfer model; not runtime implementation refinement.
function verifyBatch(){
const max=3;
const states=[];for(const a of [0,1])for(const b of [0,1])for(const ra of [1,2,3])for(const rb of [1,2,3])for(const pa of [false,true])for(const pb of [false,true])states.push([{owner:a,rev:ra,pin:pa},{owner:b,rev:rb,pin:pb}]);
const commands=[];for(const source of [0,1])for(const target of [0,1])for(const x of [1,2,3])for(const y of [1,2,3])for(const ids of [[0],[1],[0,1],[1,0],[0,0],[1,1],[]])commands.push({source,target,ids,expected:[x,y]});
function batch(s,c,mutant=""){const out=s.map(x=>({...x}));if(c.source===c.target||!c.ids.length||new Set(c.ids).size!==c.ids.length)return out;const valid=i=>out[i].owner===c.source&&(mutant==="ignoreRevision"||out[i].rev===c.expected[i])&&(mutant==="ignorePin"||!out[i].pin)&&(mutant==="wrap"||out[i].rev<max);if(mutant!=="partial"&&!c.ids.every(valid))return out;for(const i of c.ids){if(!valid(i))return out;out[i].owner=c.target;out[i].rev=out[i].rev===max?1:out[i].rev+1;}return out}
let cases=0,accepted=0;const mutants={partial:0,ignoreRevision:0,ignorePin:0,wrap:0};
for(const s of states)for(const c of commands){const ok=c.source!==c.target&&c.ids.length>0&&new Set(c.ids).size===c.ids.length&&c.ids.every(i=>s[i].owner===c.source&&s[i].rev===c.expected[i]&&!s[i].pin&&s[i].rev<max);const expected=s.map((x,i)=>ok&&c.ids.includes(i)?{...x,owner:c.target,rev:x.rev+1}:x);const a=batch(s,c);if(JSON.stringify(a)!==JSON.stringify(expected))throw Error("batch mismatch");cases++;if(ok)accepted++;for(const m of Object.keys(mutants))if(JSON.stringify(batch(s,c,m))!==JSON.stringify(expected))mutants[m]++}
if(Object.values(mutants).some(x=>!x))throw Error("negative control escaped");
return {states:states.length,commands:commands.length,cases,accepted,mutants};
}
console.log(JSON.stringify(verifyBatch()));
