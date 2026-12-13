"use strict";
// Synthetic JSON reference; not native Rust or live API execution.
function exercise(){
 const make=()=>({apiVersion:"apps/v1",kind:"Deployment",metadata:{uid:"u",namespace:"n",name:"d",resourceVersion:"opaque",generation:3},spec:{replicas:2},status:{observedGeneration:3,replicas:2,readyReplicas:2,updatedReplicas:2}});
 const count=(v)=>Number.isSafeInteger(v)&&v>=0&&v<=2147483647;
 function decide(v,mutant=""){
  const m=v.metadata,s=v.spec,t=v.status;
  if(v.apiVersion!=="apps/v1"||v.kind!=="Deployment"||!m||!s||!t)return false;
  if(["uid","namespace","name","resourceVersion"].some(k=>typeof m[k]!=="string"||!m[k]))return false;
  if(m.uid!=="u"||m.namespace!=="n"||m.name!=="d")return false;
  if(!Number.isSafeInteger(m.generation)||m.generation<=0||!Number.isSafeInteger(t.observedGeneration)||t.observedGeneration<0||t.observedGeneration!==m.generation)return false;
  if(mutant!=="pause"&&s.paused!==undefined&&s.paused!==false)return false;
  if(mutant!=="terminating"&&t.terminatingReplicas!==undefined&&t.terminatingReplicas!==0)return false;
  if(m.deletionTimestamp!=null)return false;
  const vals=[s.replicas,t.replicas,t.readyReplicas,t.updatedReplicas];
  if(mutant!=="missing"&&!vals.every(count))return false;
  if(mutant==="missing"&&vals.some(x=>x!==undefined&&!count(x)))return false;
  return vals.every(x=>x===s.replicas||(mutant==="missing"&&x===undefined))&&s.replicas<3;
 }
 const tests=[];
 for(const key of ["replicas","readyReplicas","updatedReplicas","observedGeneration"]){
  for(const value of [undefined,null,-1,"2",2.5,2147483648,4294967296]){
   const v=make();if(value===undefined)delete v.status[key];else v.status[key]=value;tests.push([v,false]);
  }
 }
 for(const [part,key,vals] of [["metadata","uid",["","replacement",null]],["metadata","resourceVersion",["",null]],["metadata","generation",[0,-1,4]],["metadata","deletionTimestamp",["date"]],["spec","paused",[true,null,"false"]],["status","terminatingReplicas",[1,null,-1]],["status","readyReplicas",[0,1,3]],["status","updatedReplicas",[0,1,3]]]){
  for(const value of vals){const v=make();v[part][key]=value;tests.push([v,false]);}
 }
 for(const n of [0,1,2,3,4]){const v=make();v.spec.replicas=n;for(const k of ["replicas","readyReplicas","updatedReplicas"])v.status[k]=n;tests.push([v,n<3]);}
 const mutants={pause:0,terminating:0,missing:0};let growth=0;
 for(const [v,want] of tests){if(decide(v)!==want)throw Error("reference mismatch");if(want)growth++;for(const key of Object.keys(mutants))if(decide(v,key)!==want)mutants[key]++;}
 if(Object.values(mutants).some(n=>n===0))throw Error("undetected mutant");
 return {fixtures:tests.length,growth,mutants};
}
console.log(JSON.stringify(exercise()));
