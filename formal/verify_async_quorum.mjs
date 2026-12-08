// Three durable acceptors; two unique ballots; separate per-node prepare snapshots with delayed collection. No Byzantine behavior, no rollback, no liveness proof.
function verifyAsyncQuorum(mode="correct"){
 const quorum=mode==="minority"?1:2, initial={p:[0,0,0],a:[0,0,0],v:[0,0,0],r:[[-1,-1,-1],[-1,-1,-1]],proposal:[0,0],votes:[0,0]};
 const pop=x=>(x&1)+((x>>1)&1)+((x>>2)&1),key=JSON.stringify,q=[initial],seen=new Set([key(initial)]);
 let edges=0,violations=0,first=null;
 function add(s,action,f){
  const n=JSON.parse(key(s));f(n);edges++;
  if(pop(n.votes[0])>=quorum&&pop(n.votes[1])>=quorum&&n.proposal[0]!==n.proposal[1]){violations++;first??={action,s,n};return;}
  const k=key(n);if(!seen.has(k)){seen.add(k);q.push(n)}
 }
 for(let j=0;j<q.length;j++){
  const s=q[j];
  for(let b=1;b<=2;b++){
   let bi=b-1;
   for(let i=0;i<3;i++){
    if(s.r[bi][i]===-1&&s.p[i]<=b&&!s.proposal[bi])add(s,`prepare(${b},${i})`,n=>{n.p[i]=b;n.r[bi][i]=s.a[i]*3+s.v[i]});
    if(s.proposal[bi]&&(s.p[i]<=b||mode==="ignorePromise")&&!(s.votes[bi]&(1<<i)))add(s,`accept(${b},${i})`,n=>{n.p[i]=Math.max(b,s.p[i]);n.a[i]=b;n.v[i]=s.proposal[bi];n.votes[bi]|=1<<i});
   }
   if(!s.proposal[bi]){
    const replies=s.r[bi].filter(x=>x>=0);
    if(replies.length>=quorum){
     const max=Math.max(...replies),value=mode==="ignoreAccepted"||max===0?b:max%3;
     add(s,`choose(${b},${value})`,n=>n.proposal[bi]=value);
    }
   }
  }
 }
 return {mode,states:seen.size,edges,violations,first};
}
const results=['correct','minority','ignorePromise','ignoreAccepted'].map(verifyAsyncQuorum);
console.log(JSON.stringify(results));
if(results[0].violations||results.slice(1).some(r=>!r.violations))throw Error('verification failed');
