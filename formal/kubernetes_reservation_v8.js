"use strict";
// Abstract local reservation safety model; no remote execution or release.
function verify(){
 const initial={epoch:1,target:2,active:null};
 const queue=[initial],seen=new Set([JSON.stringify(initial)]);
 let edges=0,admitted=0,blocked=0;
 const mutants={doubleReserve:0,reviseWhileReserved:0,releaseOnUnknown:0};
 function add(s){edges++;const k=JSON.stringify(s);if(!seen.has(k)){seen.add(k);queue.push(s)}}
 for(let i=0;i<queue.length;i++){
  const s=queue[i];
  if(s.active===null){
   for(const op of [1,2]){add({...s,active:{op,epoch:s.epoch,target:s.target,state:"reserved"}});admitted++}
   if(s.epoch<3)for(const target of [2,3])add({...s,epoch:s.epoch+1,target});
  }else{
   if(s.active.epoch!==s.epoch||s.active.target!==s.target)throw Error("policy changed while reserved");
   blocked+=2;mutants.doubleReserve++;
   if(s.epoch<3)mutants.reviseWhileReserved++;
   if(s.active.state==="reserved")add({...s,active:{...s.active,state:"uncertain"}});
   else mutants.releaseOnUnknown++;
  }
  add(s); // crash/reopen preserves the committed state
 }
 if(Object.values(mutants).some(n=>!n))throw Error("negative control absent");
 return {states:seen.size,edges,admitted,blocked,mutants};
}
console.log(JSON.stringify(verify()));
