// Two fixed providers, trusted authentication and activation certificate; abstract admission only.
function verifyMultiProvider(){
 const initial={active:1,pending:0,fences:[1,1],acks:[0,0]};
 const actions=[];for(const op of ["prepare","install","ack","activate","command"])for(const t of [1,2,3])for(const i of [0,1])for(const auth of [false,true])actions.push({op,t,i,auth});
 const key=JSON.stringify;
 function step(s,a,m=""){
  let n={...s,fences:[...s.fences],acks:[...s.acks]},admit=false;const {op,t,i,auth}=a;
  if(!auth&&m!=="ignoreAuth")return {n,admit};
  if(op==="prepare"&&t===s.active&&!s.pending&&t<3){n.pending=t+1;n.acks=[0,0];}
  if(op==="install"&&t===s.pending&&t>s.fences[i])n.fences[i]=t;
  if(op==="ack"&&t===s.pending&&t>0&&(s.fences[i]===t||m==="ignoreFence"))n.acks[i]=t;
  if(op==="activate"&&t===s.pending&&t>0&&(m==="oneAck"?s.acks.includes(t):s.acks.every(x=>x===t))){n.active=t;n.pending=0;n.acks=[0,0];}
  if(op==="command"&&t===s.fences[i]&&(m==="ignoreActivation"||t<=s.active))admit=true;
  return {n,admit};
 }
 const q=[initial],seen=new Set([key(initial)]),mutants={ignoreAuth:0,ignoreFence:0,oneAck:0,ignoreActivation:0};let cases=0,admissions=0,changes=0;
 for(let k=0;k<q.length;k++)for(const a of actions){
  const s=q[k],{n,admit}=step(s,a);
  if(n.active<s.active||n.fences.some((x,i)=>x<s.fences[i]||x<n.active||x>(n.pending||n.active)))throw Error("fence invariant");
  if(n.pending!==0&&n.pending!==n.active+1)throw Error("pending");
  if(n.acks.some((x,i)=>x!==0&&(x!==n.pending||x!==n.fences[i])))throw Error("ack");
  if(admit&&(!a.auth||a.t!==s.active||a.t!==s.fences[a.i]))throw Error("admission");
  if(!a.auth&&key(n)!==key(s))throw Error("auth");
  cases++;admissions+=Number(admit);changes+=Number(key(n)!==key(s));
  for(const m of Object.keys(mutants))if(key(step(s,a,m))!==key({n,admit}))mutants[m]++;
  if(!seen.has(key(n))){seen.add(key(n));q.push(n);}
 }
 if(Object.values(mutants).some(x=>!x))throw Error("mutation escaped");
 return {states:q.length,cases,admissions,changes,mutants};
}
console.log(JSON.stringify(verifyMultiProvider()));
