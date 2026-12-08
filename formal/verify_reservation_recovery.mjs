// Bounded abstract reservation recovery; not a proof of SQLite or Rust refinement.
function verifyReservationRecovery() {
  // Bounded state exploration; a reservation is immutable until proven settled.
  const initial={revision:0,desired:1,pending:null,nextKey:1,settled:[]};
  const key=s=>JSON.stringify(s);
  const actions=["set1","set2","reserve","recover","crash","settleValid","settleWrong","settleStale"];
  function step(s,a,mutant="") {
    const t=JSON.parse(JSON.stringify(s));
    if(a==="set1"||a==="set2"){
      if(t.revision===3)return t;
      t.revision++;t.desired=Number(a.slice(-1));
      if(mutant==="overwritePending"&&t.pending)t.pending.desired=t.desired;
    }else if(a==="reserve"&&t.revision>0){
      if(t.pending&&mutant!=="doubleReserve")return t;
      if(t.nextKey>3)return t;
      t.pending={revision:t.revision,desired:t.desired,key:t.nextKey++};
    }else if(a==="recover"||a==="crash"){
      if(mutant==="loseOnCrash"&&a==="crash")t.pending=null;
    }else if(t.pending&&(a==="settleValid"||(mutant==="staleSettlement"&&a==="settleStale"))){
      t.settled.push(t.pending.key);t.pending=null;
    }
    return t;
  }
  function invariant(s,t,a){
    if(t.revision<s.revision||t.nextKey<s.nextKey)return false;
    if(t.pending&&(t.pending.revision<1||t.pending.revision>t.revision||t.settled.includes(t.pending.key)))return false;
    if(s.pending&&a!=="settleValid"&&key(s.pending)!==key(t.pending))return false;
    if(a==="settleValid"&&s.pending&&(t.pending||!t.settled.includes(s.pending.key)))return false;
    if(new Set(t.settled).size!==t.settled.length)return false;
    return true;
  }
  const seen=new Map([[key(initial),initial]]),queue=[initial];let transitions=0;
  for(let i=0;i<queue.length;i++){
    const s=queue[i];
    for(const a of actions){const t=step(s,a);transitions++;if(!invariant(s,t,a))throw Error("invariant violated");if(!seen.has(key(t))){seen.set(key(t),t);queue.push(t);}}
  }
  const mutants={overwritePending:0,doubleReserve:0,loseOnCrash:0,staleSettlement:0};
  for(const s of queue)for(const a of actions)for(const m of Object.keys(mutants))if(!invariant(s,step(s,a,m),a))mutants[m]++;
  if(Object.values(mutants).some(n=>n===0))throw Error("negative control escaped");
  return {states:queue.length,transitions,mutants};
}
console.log(JSON.stringify(verifyReservationRecovery()));
