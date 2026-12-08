// Abstract generic transition guard; not implementation refinement.
function verifyTransitions() {
 const states=["pending","accepted","running","converged","failed"];
 const legal=new Set(["pending:failed","accepted:running","accepted:converged","accepted:failed","running:converged","running:failed"]);
 const max=9223372036854775807n;
 const counts={cases:0,admitted:0,rejected:0,mutants:{genericAccept:0,ignoreReceiptID:0,ignoreReceiptTime:0,ignoreTimeRange:0,reopen:0}};
 for(const status of states)for(const next of states)for(const id of [null,0,1,2])for(const time of [null,0n,1n,max,max+1n]){
  const validId=id!==null&&id!==0, validTime=time!==null&&time>0n&&time<=max;
  const progress=next==="running"||next==="converged";
  const actual=legal.has(`${status}:${next}`)&&(!progress||validId&&validTime);
  let expected=false;
  switch(status){
   case "pending": expected=next==="failed";break;
   case "accepted":expected=next==="failed"||validId&&validTime&&["running","converged"].includes(next);break;
   case "running":expected=next==="failed"||validId&&validTime&&next==="converged";break;
  }
  if(actual!==expected)throw Error("mismatch");
  counts.cases++;counts[actual?"admitted":"rejected"]++;
  const mutants={
   genericAccept:actual||status==="pending"&&next==="accepted",
   ignoreReceiptID:legal.has(`${status}:${next}`)&&(!progress||validTime),
   ignoreReceiptTime:legal.has(`${status}:${next}`)&&(!progress||validId),
   ignoreTimeRange:legal.has(`${status}:${next}`)&&(!progress||validId&&time!==null&&time>0n),
   reopen:actual||status==="converged"&&next==="running"&&validId&&validTime
  };
  for(const k of Object.keys(mutants))if(mutants[k]!==actual)counts.mutants[k]++;
 }
 if(Object.values(counts.mutants).some(n=>!n))throw Error("mutation escaped");
 return counts;
}
console.log(JSON.stringify(verifyTransitions()));
