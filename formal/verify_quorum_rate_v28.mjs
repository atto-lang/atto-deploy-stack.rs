// Bounded token bucket model, unit credits and discrete time, 3 peers/2 entries. Mutation controls are explicit forbidden transitions.
function verify(mode="correct"){
 const initial={g:3,p:[-1,-1,-1],spent:0,t:0};const q=[initial],seen=new Set([JSON.stringify(initial)]);let edges=0,bad=0;
 function add(s,t,invalid){edges++;if(invalid||t.g<0||t.g>3||t.p.filter(x=>x>=0).length>2||t.p.some(x=>x>2)||t.spent>3+t.t){bad++;return}const k=JSON.stringify(t);if(!seen.has(k)){seen.add(k);q.push(t)}}
 for(let i=0;i<q.length;i++){const s=q[i];
  if(s.t<4){const t={...s,t:s.t+1,g:Math.min(3,s.g+1),p:s.p.map(v=>v<0?-1:Math.min(2,v+1))};add(s,t,false)}
  for(let peer=0;peer<3;peer++){
   const t={...s,p:[...s.p]};if(t.g<1){if(mode==="ignore-global")add(s,{...t,g:-1},true);continue}
   if(t.p[peer]<0&&t.p.filter(x=>x>=0).length===2){const idx=t.p.findIndex(x=>x===2);if(idx<0){if(mode==="evict-debt"){const j=t.p.findIndex(x=>x>=0);t.p[j]=-1;add(s,t,true)}continue}t.p[idx]=-1}
   if(t.p[peer]<0)t.p[peer]=2;
   if(t.p[peer]<1){if(mode==="ignore-peer")add(s,t,true);if(mode==="partial-debit")add(s,{...t,g:t.g-1},true);continue}
   t.g--;t.p[peer]--;t.spent++;add(s,t,false);
  }
  for(let peer=0;peer<3;peer++)if(s.p[peer]>=0&&s.p[peer]<2&&mode==="reconnect-reset"){const t={...s,p:[...s.p]};t.p[peer]=-1;add(s,t,true)}
 }
 return {mode,states:q.length,edges,violations:bad}
}
const modes=["correct","ignore-global","ignore-peer","evict-debt","partial-debit","reconnect-reset"];
const results=modes.map(verify);
console.log(JSON.stringify(results,null,2));
if(results[0].violations||results.slice(1).some(x=>!x.violations))throw Error('gate');
