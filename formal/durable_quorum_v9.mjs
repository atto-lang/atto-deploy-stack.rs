// Bounded promise-only durability model; assumes serialized transactions and atomic commit.
// No replicated log or arbitrary valid-snapshot rollback resistance is claimed.
function verify(mode="correct"){
 const start={durable:0,volatile:0,phase:0,ack:0,request:0};
 const q=[start],seen=new Set([JSON.stringify(start)]);
 let edges=0,violations=0,first=null;
 const add=(s,label,f)=>{
  const t={...s};f(t);edges++;
  if(t.durable<s.durable||t.ack>t.durable||t.ack<s.ack){violations++;first??={label,source:s,target:t};return}
  const k=JSON.stringify(t);if(!seen.has(k)){seen.add(k);q.push(t)}
 };
 for(let i=0;i<q.length;i++){
  const s=q[i];
  if(s.phase===0)for(let b=1;b<=3;b++){
   if(b<s.durable&&mode!=="stale-admission")continue;
   add(s,"begin "+b,t=>{t.request=b;t.volatile=s.durable;t.phase=1});
  }
  if(s.phase===1)add(s,"write",t=>{t.volatile=s.request;t.phase=2});
  if(s.phase===2)add(s,"commit",t=>{t.durable=t.volatile;t.phase=3});
  if(s.phase===3||(mode==="early-ack"&&s.phase===2))add(s,"ack",t=>{t.ack=Math.max(s.ack,s.request);t.phase=0;t.request=0;t.volatile=t.durable});
  add(s,"crash",t=>{if(mode==="lost-commit")t.durable=0;t.volatile=t.durable;t.phase=0;t.request=0});
 }
 return {mode,states:seen.size,edges,violations,first}
}
const modes=["correct","early-ack","lost-commit","stale-admission"];
const results=modes.map(verify);
console.log(JSON.stringify(results,null,2));
if(results[0].violations||results.slice(1).some(x=>!x.violations))throw Error('verification gate');
