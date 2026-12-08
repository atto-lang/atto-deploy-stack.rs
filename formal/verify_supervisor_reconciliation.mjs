// Abstract reconciliation model; not proof of implementation refinement or durable storage.
function verify() {
  const states=["pending","accepted","running","converged","failed"];
  const reports=["running","converged","failed"];
  const edges=new Set(["accepted:running","accepted:converged","accepted:failed","running:converged","running:failed"]);
  let cases=0, advances=0; const mutations=new Set();
  function admit(state,report,auth,identity,oldSeq,newSeq,mutant) {
    return (auth||mutant==="ignore_auth") && (identity||mutant==="ignore_identity") &&
      (newSeq>oldSeq||mutant==="ignore_sequence") &&
      (edges.has(state+":"+report)||(mutant==="reopen_terminal"&&["converged","failed"].includes(state))||
      (mutant==="skip_receipt"&&state==="pending"));
  }
  for(const state of states)for(const report of reports)for(const auth of [false,true])for(const identity of [false,true])
  for(let oldSeq=0;oldSeq<4;oldSeq++)for(let newSeq=0;newSeq<4;newSeq++){
    const expected=auth&&identity&&newSeq>oldSeq&&(state==="accepted"||(state==="running"&&report!=="running"));
    const actual=admit(state,report,auth,identity,oldSeq,newSeq);
    if(actual!==expected)throw Error("transition mismatch");
    cases++;if(actual)advances++;
    for(const mutant of ["ignore_auth","ignore_identity","ignore_sequence","reopen_terminal","skip_receipt"])
      if(admit(state,report,auth,identity,oldSeq,newSeq,mutant)!==expected)mutations.add(mutant);
  }
  if(mutations.size!==5)throw Error("mutation control missed");
  return {cases,advances,mutants:mutations.size};
}
console.log(JSON.stringify(verify()));
