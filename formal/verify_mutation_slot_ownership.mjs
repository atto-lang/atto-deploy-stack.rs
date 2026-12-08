// Bounded abstract worker-slot ownership model; not Tokio implementation refinement.
function verifySlots() {
 const limit=2, seen=new Set();let edges=0,mutantWitnesses=0;
 // Each slot represents a worker, not a waiting HTTP caller.
 function visit(workers, depth) {
  const key=JSON.stringify([workers,depth]);if(seen.has(key))return;seen.add(key);
  if(workers.length>limit)throw Error("capacity violated");
  if(!depth)return;
  if(workers.length<limit){edges++;visit([...workers,["claim",true]],depth-1)}
  for(let i=0;i<workers.length;i++){
   const [phase,attached]=workers[i];
   const next=workers.map(x=>[...x]);
   if(attached){edges++;next[i][1]=false;visit(next,depth-1);if(workers.length===limit)mutantWitnesses++}
   const phases=["claim","send","persist"];const k=phases.indexOf(phase);
   const progress=workers.map(x=>[...x]);
   edges++;
   if(k===2)progress.splice(i,1);else progress[i][0]=phases[k+1];
   visit(progress,depth-1);
  }
 }
 visit([],8);
 if(!mutantWitnesses)throw Error("no premature-release witness");
 return {states:seen.size,edges,mutantWitnesses};
}
console.log(JSON.stringify(verifySlots()));
