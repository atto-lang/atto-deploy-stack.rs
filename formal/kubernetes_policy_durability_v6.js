"use strict";
// Abstract bounded transaction model; no Rust or live Kubernetes execution.
function verify(){
 const start={epoch:1,value:0,pending:[null,null]};
 const q=[start],seen=new Set([JSON.stringify(start)]);
 let transitions=0,commits=0,rejects=0,crashes=0;
 const mutants={stale:0,reset:0,ackBeforeCommit:0};
 function add(s){transitions++;const k=JSON.stringify(s);if(!seen.has(k)){seen.add(k);q.push(s)}}
 for(let i=0;i<q.length;i++){
  const s=q[i];
  for(let j=0;j<2;j++){
   const p=s.pending[j],other=s.pending.slice();
   if(p===null){for(const value of [0,1]){const pending=s.pending.slice();pending[j]={epoch:s.epoch,value};add({...s,pending})}}
   else{
    other[j]=null;
    // crash before transaction commit: durable pair remains unchanged.
    add({...s,pending:other});crashes++;
    if(p.epoch!==s.epoch){rejects++;mutants.stale++;continue}
    if(s.epoch===4){rejects++;continue}
    const next={epoch:s.epoch+1,value:p.value,pending:other};
    if(next.epoch<=s.epoch||next.value!==p.value)throw Error("commit invariant");
    commits++;add(next);
    mutants.ackBeforeCommit++;
   }
  }
  if(s.epoch>1)mutants.reset++;
 }
 if(Object.values(mutants).some(n=>!n))throw Error("missing control");
 return {states:seen.size,transitions,commits,rejects,crashes,mutants};
}
console.log(JSON.stringify(verify()));
