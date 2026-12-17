// Abstract response classifier; not a refinement proof of the HTTP client.
function verifyRejectionPolicy() {
  let cases=0, terminal=0, unknown=0, oldCounterexamples=0, ignoreRetryCounterexamples=0;
  const classify=(status,body,hint)=>status>=400&&status<500&&status!==408&&status!==429&&body==="valid"&&!hint;
  for(let status=100;status<=599;status++) {
    for(const body of ["valid","malformed","empty-code","missing"]) {
      for(const hint of [false,true]){
        const expected=body==="valid"&&!hint&&Array.from({length:100},(_,i)=>i+400).filter(x=>x!==408&&x!==429).includes(status);
        const actual=classify(status,body,hint);
        if(actual!==expected)throw Error("classification mismatch");
        cases++;if(actual)terminal++;else unknown++;
        const old=status>=400&&status<500&&(body!=="valid"||!hint);
        const ignoresRetry=status>=400&&status<500&&status!==408&&status!==429&&body==="valid";
        if(old&&!expected)oldCounterexamples++;
        if(ignoresRetry&&!expected)ignoreRetryCounterexamples++;
      }
    }
  }
  if(!oldCounterexamples||!ignoreRetryCounterexamples||terminal!==98)throw Error("coverage failure");
  return {cases,terminal,nonterminal:unknown,oldCounterexamples,ignoreRetryCounterexamples};
}
console.log(JSON.stringify(verifyRejectionPolicy()));
