// Bounded symbolic authentication/transaction reference. Assumes perfect authentication and atomic storage, not cryptographic or consensus proof.
function verify(mode="correct"){
 const start={durable:0,stage:0,request:0,auth:false,issued:0};
 const q=[start],seen=new Set([JSON.stringify(start)]);let edges=0,bad=0;
 function add(s,f){const t={...s};const invalid=f(t);edges++;if(invalid||t.durable<s.durable||t.issued>t.durable){bad++;return}const k=JSON.stringify(t);if(!seen.has(k)){seen.add(k);q.push(t)}}
 for(let i=0;i<q.length;i++){
  const s=q[i];
  if(s.stage===0)for(let b=1;b<=3;b++)for(const domain of [false,true])for(const roster of [false,true])for(const key of [false,true]){
   const valid=domain&&roster&&key;
   if(b<s.durable||(!domain&&mode!=="ignore-domain")||(!roster&&mode!=="ignore-roster")||(!key&&mode!=="ignore-key"))continue;
   add(s,t=>{t.stage=1;t.request=b;t.auth=valid});
  }
  if(s.stage===1)add(s,t=>{t.durable=s.request;t.stage=2;return !s.auth});
  if(s.stage===2||s.stage===1&&mode==="early-response")add(s,t=>{t.issued=Math.max(s.issued,s.request);t.stage=0;t.request=0;t.auth=false;return s.stage!==2||!s.auth});
  if(s.stage!==0)add(s,t=>{t.stage=0;t.request=0;t.auth=false});
 }
 return {mode,states:q.length,edges,violations:bad}
}
const modes=["correct","ignore-domain","ignore-roster","ignore-key","early-response"];
const results=modes.map(verify);
console.log(JSON.stringify(results,null,2));
if(results[0].violations||results.slice(1).some(x=>!x.violations))throw Error('gate');
