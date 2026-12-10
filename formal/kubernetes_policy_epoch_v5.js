"use strict";
// Reduced-domain admission and full-width boundary reference; not Rust execution.
function verify(){
 const MAX=(1n<<64n)-1n;
 const next=e=>e>0n&&e<MAX?e+1n:null;
 let cases=0,admitted=0,aba=0;
 const mutants={ignoreEpoch:0,wrapEpoch:0,acceptZero:0};
 for(let old=1;old<=6;old++)for(let cur=0;cur<=6;cur++)for(let orig=1;orig<=4;orig++)for(let now=1;now<=4;now++)for(let cap=1;cap<=4;cap++)for(let curCap=1;curCap<=4;curCap++){
  const eligible=orig>1&&orig<=cap&&now>1&&now<=curCap;
  const same=orig===now&&cap===curCap;
  const result=eligible&&same&&old===cur;
  const expected=eligible&&same&&old===cur&&cur!==0;
  if(result!==expected)throw Error("epoch admission");
  if(result)admitted++;
  if(eligible&&same&&cur>old)aba++;
  if(!expected&&eligible&&same)mutants.ignoreEpoch++;
  cases++;
 }
 const boundary=[0n,1n,2n,(1n<<32n)-1n,1n<<32n,(1n<<63n)-1n,1n<<63n,MAX-1n,MAX];
 for(const e of boundary){
  const n=next(e);
  const expected=e===0n||e===MAX?null:e+1n;
  if(n!==expected)throw Error("boundary");
  if(e===MAX&&((e+1n)&MAX)!==expected)mutants.wrapEpoch++;
  if(e===0n&&e+1n!==expected)mutants.acceptZero++;
 }
 if(Object.values(mutants).some(n=>n===0))throw Error("negative control missing");
 return {cases,admitted,aba,boundary:boundary.length,mutants};
}
console.log(JSON.stringify(verify()));
