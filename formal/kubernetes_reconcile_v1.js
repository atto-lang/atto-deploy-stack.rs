"use strict";
// Reduced-domain reference model; not execution of Rust or Kubernetes.
function verify(){
 let cases=0, writes=0, blocked=0;
 for(let n=0;n<=5;n++)for(let cap=0;cap<=4;cap++)for(let spec=0;spec<=4;spec++)for(let actual=0;actual<=4;actual++)for(let ready=0;ready<=4;ready++)for(let updated=0;updated<=4;updated++)for(let flags=0;flags<32;flags++){
  const identity=(flags&7)===0, generation=(flags&8)===0, terminating=(flags&16)!==0;
  const stable=generation&&!terminating&&actual===spec&&ready===spec&&updated===spec;
  const decision=!identity?"reject_identity":n>cap?"reject_capacity":!stable?"wait":n===spec?"no_change":n<spec?"drain":"grow";
  const expectedGrowth=identity&&n<=cap&&generation&&!terminating&&actual===spec&&ready===spec&&updated===spec&&n>spec;
  if((decision==="grow")!==expectedGrowth)throw Error("growth mismatch");
  if(decision==="grow"){writes++;if(n<=spec||n>cap)throw Error("unsafe write");}
  if(identity&&n<=cap&&stable&&n<spec){blocked++;if(decision!=="drain")throw Error("unsafe shrink");}
  cases++;
 }
 return {cases,writes,blocked};
}
console.log(JSON.stringify(verify()));
