"use strict";
function verify(){
 // A finite model of two reconcilers, policy changes, replacement and retries.
 // Atomic server preconditions and serialized policy epochs are assumptions.
 const initial={uid:0,version:0,replicas:1,target:2,cap:3,epoch:0,pending:[null,null]};
 const key=s=>JSON.stringify(s);
 const queue=[initial],seen=new Set([key(initial)]);
 let transitions=0,commits=0,rejected=0;
 const mutants={ignoreUid:0,ignoreVersion:0,ignorePolicy:0};
 const can=(s,p,m="")=>p!==null&&(m==="ignoreUid"||p.uid===s.uid)&&(m==="ignoreVersion"||p.version===s.version)&&(m==="ignorePolicy"||p.epoch===s.epoch&&p.target===s.target&&p.cap===s.cap)&&p.target>s.replicas&&p.target<=p.cap;
 function push(s){transitions++;const k=key(s);if(!seen.has(k)){seen.add(k);queue.push(s)}}
 for(let i=0;i<queue.length;i++){
  const s=queue[i];
  for(let j=0;j<2;j++){
   if(s.pending[j]===null&&s.target>s.replicas&&s.target<=s.cap){
    const pending=s.pending.slice();pending[j]={uid:s.uid,version:s.version,epoch:s.epoch,target:s.target,cap:s.cap};push({...s,pending});
   }
   const p=s.pending[j];
   if(p!==null){
    const pending=s.pending.slice();pending[j]=null;
    const valid=can(s,p);
    for(const m of Object.keys(mutants))if(!valid&&can(s,p,m))mutants[m]++;
    if(valid&&s.version<2){const next={...s,pending,version:s.version+1,replicas:p.target};if(next.replicas<=s.replicas||next.replicas>s.cap||p.uid!==s.uid||p.epoch!==s.epoch)throw Error("invariant");commits++;push(next)}
    else if(!valid){rejected++;push({...s,pending})}
   }
  }
  if(s.epoch<1)for(const [target,cap] of [[1,2],[3,3],[2,2]])push({...s,target,cap,epoch:s.epoch+1});
  if(s.uid===0)push({...s,uid:1,version:0,replicas:1});
  if(s.version<2)push({...s,version:s.version+1});
 }
 if(Object.values(mutants).some(n=>!n))throw Error("undetected mutant");
 return {states:seen.size,transitions,commits,rejected,mutants};
}
console.log(JSON.stringify(verify()));
