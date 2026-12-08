// Bounded logical permit model (3 global, 2 per normalized peer, 4 slots). Not OS socket lifetime proof.
function verify(mode="correct") {
 const q=[{slots:[-1,-1,-1,-1],counts:[0,0,0],active:0}],seen=new Set([JSON.stringify(q[0])]);let edges=0,violations=0;
 const norm=p=>p===2?0:p;
 function add(s,fn){const t=JSON.parse(JSON.stringify(s));fn(t);edges++;const live=t.slots.filter(x=>x>=0);const actual=[0,1].map(p=>live.filter(x=>norm(x)===p).length);if(live.length>3||actual.some(x=>x>2)||t.active!==live.length||t.counts.reduce((a,b)=>a+b,0)!==live.length||t.counts[0]!==actual[0]||t.counts[1]!==actual[1]||t.counts[2]!==0){violations++;return}const k=JSON.stringify(t);if(!seen.has(k)){seen.add(k);q.push(t)}}
 for(let i=0;i<q.length;i++){const s=q[i];for(let j=0;j<4;j++){
  if(s.slots[j]===-1)for(let p=0;p<3;p++){const key=mode==="alias"?p:norm(p);if(s.active>=3&&mode!=="global"||s.counts[key]>=2&&mode!=="peer")continue;add(s,t=>{t.slots[j]=p;t.active++;t.counts[key]++})}
  else {const key=norm(s.slots[j]);add(s,t=>{t.slots[j]=-1;if(mode!=="leak"){t.active--;t.counts[key]--}});}
 }}
 return {mode,states:q.length,edges,violations}
}
const modes=["correct","global","peer","alias","leak"];
const results=modes.map(verify);
console.log(JSON.stringify(results,null,2));
if(results[0].violations||results.slice(1).some(x=>!x.violations))throw Error('gate');
