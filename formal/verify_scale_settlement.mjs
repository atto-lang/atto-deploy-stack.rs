// Bounded abstract settlement gate. Assumes authenticated observations and a matching clock domain.
function verifySettlement() {
 let cases=0,accepted=0;const violations={boot:0,key:0,generation:0,timestamp:0,receipt:0,ready:0};
 for(const boot of [false,true])for(const key of [false,true])for(const gen of [0,1,2])for(const sampled of [0,1,2,3])for(const receipt of [0,1,2])for(const ready of [0,1,2])for(const pending of [false,true]){
 const g={boot,key,generation:gen>1,timestamp:sampled>=2,receipt:receipt===2,ready:ready===2};
 const actual=pending&&Object.values(g).every(Boolean);
 const expected=pending&&boot&&key&&gen===2&&[2,3].includes(sampled)&&receipt===2&&ready===2;
 cases++;if(actual!==expected)throw Error("mismatch");if(actual)accepted++;
 for(const k of Object.keys(violations))if(pending&&Object.entries(g).every(([name,v])=>name===k||v)&&!expected)violations[k]++;
 }
 if(Object.values(violations).some(x=>!x))throw Error("undetected mutant");
 return {cases,accepted,rejected:cases-accepted,violations};
}
console.log(JSON.stringify(verifySettlement()));
