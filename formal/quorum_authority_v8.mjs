// Single-slot bounded Paxos-style model, not a consensus implementation.
// Atomic prepare quorum snapshot, globally unique ballots, non-Byzantine nodes.
// Arbitrary acceptor subsets and ordering model omission/delay, not explicit network queues.
// Historical vote masks preserve chosen decisions through restart.
function verify(mode="correct") {
 const quorum=mode==="minority-quorum"?1:2, pop=x=>((x&1)!==0)+((x&2)!==0)+((x&4)!==0);
 // Three durable acceptors, two globally unique ballots, two proposed ownership values.
 // Prepare receives an atomic quorum snapshot; accept requests can interleave individually.
 const init={p:[0,0,0],a:[0,0,0],v:[0,0,0],proposal:[0,0],votes:[0,0]};
 const key=s=>JSON.stringify(s), q=[init], seen=new Set([key(init)]);
 let edges=0,violations=0,first=null;
 const add=(s,label,f)=>{
  const t=JSON.parse(key(s)); f(t);edges++;
  if(pop(t.votes[0])>=quorum&&pop(t.votes[1])>=quorum&&t.proposal[0]!==t.proposal[1]){violations++;first??={label,source:s,target:t};return;}
  const k=key(t);if(!seen.has(k)){seen.add(k);q.push(t);}
 };
 for(let i=0;i<q.length;i++){
  const s=q[i];
  for(let b=1;b<=2;b++){
   if(!s.proposal[b-1])for(let m=1;m<8;m++){
    if(pop(m)<quorum)continue;
    const ns=[0,1,2].filter(n=>m&(1<<n));
    if(ns.some(n=>s.p[n]>b))continue;
    let highest=0,value=b;
    for(const n of ns)if(s.a[n]>highest){highest=s.a[n];value=s.v[n];}
    if(mode==="ignore-accepted")value=b;
    add(s,`prepare(${b},${m})`,t=>{t.proposal[b-1]=value;for(const n of ns)t.p[n]=b;});
   }
   if(s.proposal[b-1])for(let n=0;n<3;n++){
    if(mode!=="ignore-promise"&&s.p[n]>b)continue;
    add(s,`accept(${b},${n})`,t=>{t.p[n]=Math.max(t.p[n],b);t.a[n]=b;t.v[n]=t.proposal[b-1];t.votes[b-1]|=1<<n;});
   }
  }
  for(let n=0;n<3;n++)add(s,`restart(${n})`,t=>{
   if(mode==="volatile-accepted"){t.a[n]=0;t.v[n]=0;}
   if(mode==="volatile-promise")t.p[n]=0;
  });
 }
 return {mode,states:seen.size,edges,violations,first};
}
const modes=["correct","minority-quorum","ignore-accepted","ignore-promise","volatile-accepted","volatile-promise"];
const results=modes.map(verify);
console.log(JSON.stringify(results,null,2));
if(results[0].violations||results.slice(1).some(r=>!r.violations))throw Error('negative control failed');
