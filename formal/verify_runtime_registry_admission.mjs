// Bounded abstract registry model: capacity 4, six non-nil IDs.
// This is not an implementation refinement proof.
function verifyRegistryAdmission(){
 const capacity=4,ids=[0,1,2,3,4,5,6];let states=0,transitions=0,accepted=0,mutantViolations={nil:0,capacity:0,duplicate:0};
 for(let bits=0;bits<64;bits++){
  const initial=ids.slice(1).filter((id,i)=>bits&(1<<i));if(initial.length>capacity)continue;states++;
  for(const id of ids){transitions++;
   const admit=id!==0&&initial.length<capacity&&!initial.includes(id);
   const next=admit?[...initial,id]:initial.slice();
   if(next.length>capacity||next.includes(0)||new Set(next).size!==next.length||(!admit&&next.join()!==initial.join()))throw Error("invariant");
   if(admit)accepted++;
   if(id===0&&initial.length<capacity)mutantViolations.nil++;
   if(id!==0&&initial.length===capacity&&!initial.includes(id))mutantViolations.capacity++;
   if(id!==0&&initial.length<capacity&&initial.includes(id))mutantViolations.duplicate++;
  }
 }
 if(Object.values(mutantViolations).some(v=>v===0))throw Error("negative control escaped");
 return {states,transitions,accepted,rejected:transitions-accepted,mutantViolations};
}
console.log(JSON.stringify(verifyRegistryAdmission()));
