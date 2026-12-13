"use strict";
// Abstract guard and CAS model; no native Rust or Kubernetes API execution.
function check(){
 const mutants={namespace:0,uid:0,controller:0,deletion:0,kind:0};let cases=0,admitted=0;
 for(let bits=0;bits<1024;bits++){
  const flags=Array.from({length:10},(_,i)=>Boolean(bits&(1<<i)));
  const [nsR,nsP,uidD,uidR,ctrlD,ctrlR,liveR,liveP,kindR,kindP]=flags;
  const expect=bits===1023;
  const result=(omit)=> (omit==="namespace"||nsR&&nsP)&&(omit==="uid"||uidD&&uidR)&&(omit==="controller"||ctrlD&&ctrlR)&&(omit==="deletion"||liveR&&liveP)&&(omit==="kind"||kindR&&kindP);
  if(result("")!==expect)throw Error("admission mismatch");if(expect)admitted++;
  for(const key of Object.keys(mutants))if(result(key)!==expect)mutants[key]++;
  cases++;
 }
 // Abstract compare-and-swap rule: only matching object version and UID can commit.
 let races=0,stale=0;
 for(let a=2;a<=4;a++)for(let b=2;b<=4;b++)for(let replacement=0;replacement<2;replacement++)for(let order=0;order<2;order++){
  let version=0,uid=replacement?2:1,replicas=1,commits=0;
  for(const target of order?[b,a]:[a,b]){
   if(uid===1&&version===0){replicas=target;version++;commits++;}else stale++;
  }
  if(commits!==(replacement?0:1)||replicas!==(replacement?1:order?b:a))throw Error("CAS invariant");races++;
 }
 return {cases,admitted,mutants,races,stale};
}
console.log(JSON.stringify(check()));
