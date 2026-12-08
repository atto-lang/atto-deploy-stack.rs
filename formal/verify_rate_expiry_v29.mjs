// Bounded indexed eviction versus scanning oracle; reduced credits, 3 peers, 2 entries.
function run(){
 const scale=10n, cfg={cap:30n,rate:3n,gcap:40n,grate:5n,max:2};
 const start={now:0n,g:cfg.gcap,last:0n,peers:[],index:[]};
 const encode=s=>JSON.stringify(s,(_,v)=>typeof v==="bigint"?v.toString():v);
 const refill=(b,cap,rate,t)=>{let c=b.credit+(t-b.last)*rate;return c>cap?cap:c};
 const clone=s=>({ ...s,peers:s.peers.map(p=>({...p})),index:s.index.map(p=>({...p}))});
 function step(s,ip,t,indexed,mutant=""){
  let x=clone(s);if(t<x.last)return [x,"global"];
  x.g=refill({credit:x.g,last:x.last},cfg.gcap,cfg.grate,t);x.last=t;x.now=t;
  if(x.g<scale)return [x,"global"];
  let p=x.peers.find(p=>p.ip===ip),credit=p?refill(p,cfg.cap,cfg.rate,t):cfg.cap;
  if(credit<scale)return [x,"peer"];
  if(!p&&x.peers.length===cfg.max){
   const candidates=indexed?x.index.filter((_,i)=>i===0):x.peers.filter(p=>refill(p,cfg.cap,cfg.rate,t)===cfg.cap).sort((a,b)=>a.full<b.full?-1:a.full>b.full?1:a.ip-b.ip);
   const v=candidates[0];if(!v||v.full>t&&mutant!=="premature")return [x,"table"];
   x.peers=x.peers.filter(p=>p.ip!==v.ip);x.index=x.index.filter(p=>p.ip!==v.ip);
  }
  credit-=scale;let debt=cfg.cap-credit;let full=t+(mutant==="floor"?debt/cfg.rate:(debt+cfg.rate-1n)/cfg.rate);
  x.peers=x.peers.filter(p=>p.ip!==ip);x.peers.push({ip,credit,last:t,full});x.peers.sort((a,b)=>a.ip-b.ip);
  if(mutant!=="stale")x.index=x.index.filter(p=>p.ip!==ip);
  x.index.push({ip,full});x.index.sort((a,b)=>a.full<b.full?-1:a.full>b.full?1:a.ip-b.ip);
  x.g-=scale;return [x,"ok"];
 }
 let q=[start],seen=new Set([encode(start)]),edges=0;const mutants={premature:0,floor:0,stale:0};
 for(let i=0;i<q.length;i++){const s=q[i];for(const dt of [0n,1n,2n,4n,10n]){if(s.now+dt>12n)continue;for(let ip=0;ip<3;ip++){
  let [a,r]=step(s,ip,s.now+dt,true),[b,w]=step(s,ip,s.now+dt,false);edges++;
  if(r!==w||encode(a)!==encode(b)||a.index.length!==a.peers.length)throw Error("mismatch");
  for(const m of Object.keys(mutants)){const [c,z]=step(s,ip,s.now+dt,true,m);if(z!==r||encode(c)!==encode(a))mutants[m]++}
  let k=encode(a);if(!seen.has(k)){seen.add(k);q.push(a);}
 }}}
 if(Object.values(mutants).some(n=>n===0))throw Error("negative control");return {states:q.length,edges,mutants}
}
console.log(JSON.stringify(run()));
