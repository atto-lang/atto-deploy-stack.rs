// Bounded abstract desired scale settlement and reservation policy, not implementation refinement.
function verify(){
 const fields=["key","boot","advancedGeneration","desired","ready","quiescent","consistent","stateless","receipt","fingerprint","observation"];
 let cases=0,accept=0;const detected=new Set();
 for(let mask=0;mask<1<<fields.length;mask++){
  const gates=Object.fromEntries(fields.map((x,i)=>[x,Boolean(mask&(1<<i))]));
  const actual=Object.values(gates).every(Boolean);
  const expected=mask===(1<<fields.length)-1;
  if(actual!==expected)throw Error("settlement policy disagreement");
  cases++;if(actual)accept++;
  for(const field of fields)if(!expected&&fields.every(x=>x===field||gates[x]))detected.add(field);
 }
 // A two-command finite state reference: the unresolved ticket belongs to its original revision.
 let states=0, transitions=0;
 const seen=new Set();
 function visit(revision,desired,ticket,depth){
  const key=JSON.stringify([revision,desired,ticket,depth]);if(seen.has(key))return;seen.add(key);states++;
  if(ticket&&(ticket.rev>revision||ticket.rev<1||ticket.replicas<1))throw Error("ticket invariant");
  if(!depth)return;
  for(const next of [1,2,3]){
   if(revision<4){transitions++;visit(revision+1,next,ticket,depth-1);}
  }
  if(ticket){transitions++;visit(revision,desired,ticket,depth-1);transitions++;visit(revision,desired,null,depth-1);}
  else if(desired!==1){transitions++;visit(revision,desired,{rev:revision,replicas:desired},depth-1);}
 }
 visit(1,1,null,6);
 if(detected.size!==fields.length||accept!==1)throw Error("negative controls missing");
 return {cases,accepted:accept,rejected:cases-accept,mutants:detected.size,states,transitions};
}
console.log(JSON.stringify(verify()));
