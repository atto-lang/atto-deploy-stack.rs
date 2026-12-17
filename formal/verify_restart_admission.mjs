// Abstract bounded restart admission model, not Rust implementation refinement.
function verifyRestartAdmission() {
  let cases=0, accepted=0, mismatch=0;
  const violations={ignoreActorGeneration:0,ignoreProcessGeneration:0,ignoreKey:0,ignoreRouteId:0,ignoreVersion:0};
  const ids=[0,1,2], generations=[0,1,2], versions=[1,2,3], reasons=["","valid","x".repeat(513)];
  for(const version of versions)for(const process of ids)for(const key of ids)for(const route of ids)for(const body of ids)for(const routeGen of generations)for(const bodyGen of generations)for(const reason of reasons){
    const gates={ignoreVersion:version===2,ignoreProcessGeneration:process!==0,ignoreKey:key!==0,ignoreRouteId:route!==0&&route===body,ignoreActorGeneration:routeGen!==0&&routeGen===bodyGen};
    const reasonOK=reason.trim().length!==0&&reason.length<=512;
    const actual=Object.values(gates).every(Boolean)&&reasonOK;
    const expected=version===2&&process>0&&key>0&&route>0&&routeGen>0&&JSON.stringify([route,routeGen])===JSON.stringify([body,bodyGen])&&reason==="valid";
    cases++;if(actual)accepted++;if(actual!==expected)mismatch++;
    for(const k of Object.keys(violations))if(reasonOK&&Object.entries(gates).every(([name,pass])=>name===k||pass)&&!expected)violations[k]++;
  }
  if(mismatch||!accepted||Object.values(violations).some(n=>n===0))throw Error("model check failed");
  return {cases,accepted,rejected:cases-accepted,mismatch,violations};
}
console.log(JSON.stringify(verifyRestartAdmission()));
