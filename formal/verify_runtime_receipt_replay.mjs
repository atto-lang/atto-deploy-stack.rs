// Abstract bounded receipt replay model; does not prove Rust refinement.
function verifyReceiptReplay() {
 const statuses=["pending","accepted","running","converged","failed"];
 const ids=[0,1,2], times=[0n,1n,2n,9223372036854775807n,9223372036854775808n];
 const states=[{status:"pending",id:0,time:0n},{status:"failed",id:0,time:0n}];
 for(const status of statuses.slice(1))for(const id of [1,2])for(const time of [1n,2n,9223372036854775807n])states.push({status,id,time});
 function step(s,r,mutant=""){
  if(r.version!==2||r.id===0||r.time===0n||r.time>9223372036854775807n)return {decision:"unknown",state:s};
  if(s.status==="pending")return {decision:"accepted",state:{status:"accepted",id:r.id,time:r.time}};
  if((["accepted","running","converged"].includes(s.status)||mutant==="allowFailed")&&(s.id===r.id||mutant==="ignoreID")&&(s.time===r.time||mutant==="ignoreTimestamp"))return {decision:"replay",state:s};
  return {decision:"conflict",state:s};
 }
 const repr=x=>JSON.stringify(x,(_,v)=>typeof v==="bigint"?v.toString():v);
 let cases=0,accepted=0,replay=0,unknown=0,conflicts=0;
 const mutants={ignoreID:0,ignoreTimestamp:0,allowFailed:0};
 for(const s of states)for(const version of [1,2,3])for(const id of ids)for(const time of times){
 const r={version,id,time};const result=step(s,r);
 const valid=version===2&&id>0&&time>=1n&&time<=9223372036854775807n;
 const exact=valid&&s.id===id&&s.time===time&&["accepted","running","converged"].includes(s.status);
 const want=!valid?"unknown":s.status==="pending"?"accepted":exact?"replay":"conflict";
 if(result.decision!==want)throw Error("decision mismatch");
 if(want!=="accepted"&&repr(result.state)!==repr(s))throw Error("mutation on non-admission");
 if(want==="accepted"&&(result.state.id!==id||result.state.time!==time||result.state.status!=="accepted"))throw Error("bad acceptance");
 cases++;if(want==="accepted")accepted++;else if(want==="replay")replay++;else if(want==="unknown")unknown++;else conflicts++;
 for(const m of Object.keys(mutants))if(repr(step(s,r,m))!==repr(result))mutants[m]++;
 }
 if(Object.values(mutants).some(n=>!n))throw Error("negative control escaped");
 return {states:states.length,cases,accepted,replay,unknown,conflicts,mutants};
}
console.log(JSON.stringify(verifyReceiptReplay()));
