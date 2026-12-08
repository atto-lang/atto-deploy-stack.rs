// Abstract replay/permit reference; not a Rust implementation proof.
function verify() {
  const states=["pending","accepted","running","converged","failed"];
  const reports=["running","converged","failed"];
  const edges=new Set(["accepted:running","accepted:converged","accepted:failed","running:converged","running:failed"]);
  let cases=0,advances=0,replays=0;const caught=new Set();
  function classify(current,report,auth,same,previous,sequence,mutant){
    if((!auth&&mutant!=="ignore_auth")||(!same&&mutant!=="ignore_identity"))return "reject";
    if((previous>0&&sequence===previous&&current===report)||(mutant==="replay_contradiction"&&previous>0&&sequence===previous))return mutant==="duplicate_audit"?"advance":"replay";
    if(sequence>previous&&edges.has(current+":"+report))return "advance";
    return "reject";
  }
  for(const current of states)for(const report of reports)for(const auth of [false,true])for(const same of [false,true])for(let p=0;p<5;p++)for(let n=0;n<5;n++){
    const expected=!auth||!same?"reject":p>0&&p===n&&current===report?"replay":n>p&&(current==="accepted"||(current==="running"&&report!=="running"))?"advance":"reject";
    const got=classify(current,report,auth,same,p,n);if(got!==expected)throw Error("policy mismatch");cases++;if(got==="advance")advances++;if(got==="replay")replays++;
    for(const m of ["ignore_auth","ignore_identity","replay_contradiction","duplicate_audit"])if(classify(current,report,auth,same,p,n,m)!==expected)caught.add(m);
  }
  let transitions=0;
  for(let occupied=0;occupied<=16;occupied++)for(const action of ["acquire","release","cancel_before_commit","cancel_during_commit","commit_finished"]){
    const next=action==="acquire"?Math.min(16,occupied+1):["release","cancel_before_commit","commit_finished"].includes(action)?Math.max(0,occupied-1):occupied;
    if(next<0||next>16||action==="cancel_during_commit"&&next!==occupied)throw Error("capacity invariant");
    transitions++;
  }
  if(caught.size!==4)throw Error("mutation escaped");
  return {cases,advances,replays,rejected:cases-advances-replays,mutants:caught.size,capacityTransitions:transitions};
}
console.log(JSON.stringify(verify()));
