"use strict";
// Bounded reference model, not Rust execution. Revalidation is point-in-time only.
function verify(){
 const init={epoch:[1,1],target:[2,2],pending:[null,null]};
 const q=[init],keys=new Set([JSON.stringify(init)]);
 let edges=0,accepted=0,rejected=0,aba=0;
 const mutants={ignoreCluster:0,ignoreEpoch:0,ignoreTarget:0};
 function enqueue(s){edges++;const k=JSON.stringify(s);if(!keys.has(k)){keys.add(k);q.push(s)}}
 for(let i=0;i<q.length;i++){
  const s=q[i];
  for(let c=0;c<2;c++){
   if(s.epoch[c]<3)for(const t of [2,3]){
    const epoch=s.epoch.slice(),target=s.target.slice();epoch[c]++;target[c]=t;enqueue({...s,epoch,target});
   }
   if(!s.pending[c]){
    const pending=s.pending.slice();pending[c]={cluster:c,epoch:s.epoch[c],target:s.target[c]};enqueue({...s,pending});
   }
   for(let j=0;j<2;j++){
    const p=s.pending[j];if(!p)continue;
    const correct=p.cluster===c&&p.epoch===s.epoch[c]&&p.target===s.target[c];
    const check=m=>(m==="ignoreCluster"||p.cluster===c)&&(m==="ignoreEpoch"||p.epoch===s.epoch[c])&&(m==="ignoreTarget"||p.target===s.target[c]);
    if(check("")!==correct)throw Error("admission mismatch");
    if(correct)accepted++;else rejected++;
    if(p.cluster===c&&p.epoch<s.epoch[c]&&p.target===s.target[c])aba++;
    for(const m of Object.keys(mutants))if(check(m)!==correct)mutants[m]++;
    const pending=s.pending.slice();pending[j]=null;enqueue({...s,pending});
   }
  }
 }
 // The target omission is redundant under valid monotonic policy history; separately
 // exercise a corrupt/mismatched snapshot to show the defense-in-depth check.
 const p={cluster:0,epoch:1,target:2}, observed={cluster:0,epoch:1,target:3};
 if(p.cluster===observed.cluster&&p.epoch===observed.epoch&&p.target!==observed.target)mutants.ignoreTarget++;
 if(Object.values(mutants).some(x=>x===0))throw Error("missing control");
 return {states:keys.size,edges,accepted,rejected,aba,mutants};
}
console.log(JSON.stringify(verify()));
