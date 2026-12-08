// Single-slot bounded composition, 3 acceptors, 2 unique ballots, 2 values.
// Non-Byzantine, fixed membership, atomic durable prepare and bind; delayed delivery.
// Negative variants stop at first counterexample; no liveness or rollback-resistance claim.
function verify(mode="correct"){
 const start={p:[0,0,0],a:[0,0,0],v:[0,0,0],r:[[-1,-1,-1],[-1,-1,-1]],pending:[0,0],bound:[0,0],issued:[0,0],votes:[0,0,0,0]};
 const key=JSON.stringify,q=[start],seen=new Set([key(start)]);
 const pop=x=>(x&1)+((x>>1)&1)+((x>>2)&1);
 let edges=0,first=null;
 function add(s,label,f){
  if(first)return;
  const t=JSON.parse(key(s));const invalid=f(t);edges++;
  const chosen=[0,1].map(v=>[0,1].some(b=>pop(t.votes[b*2+v])>=2));
  if(invalid||t.issued.includes(3)||(chosen[0]&&chosen[1])){first={label,source:s,target:t};return;}
  const k=key(t);if(!seen.has(k)){seen.add(k);q.push(t)}
 }
 for(let i=0;i<q.length&&!first;i++){
  if(q.length>1000000)throw Error("state budget exhausted");
  const s=q[i];
  for(let bi=0;bi<2;bi++){
   const b=bi+1;
   if(!s.bound[bi]&&!s.pending[bi]){
    for(let n=0;n<3;n++)if(s.r[bi][n]===-1&&s.p[n]<=b)add(s,`prepare ${b}/${n}`,t=>{t.p[n]=b;t.r[bi][n]=s.a[n]*3+s.v[n]});
    const replies=s.r[bi].filter(x=>x>=0);
    if(replies.length>=(mode==="minority"?1:2)){
     const highest=Math.max(...replies);
     const choices=highest===0||mode==="ignore-accepted"?[1,2]:[highest%3];
     for(const v of choices)add(s,`select ${b}/${v}`,t=>{t.pending[bi]=v});
    }
   }
   if(s.pending[bi])add(s,`commit ${b}`,t=>{t.bound[bi]=s.pending[bi];t.pending[bi]=0});
   const issue=s.bound[bi]||(mode==="early-issue"?s.pending[bi]:0);
   if(issue&&!(s.issued[bi]&issue))add(s,`issue ${b}/${issue}`,t=>{t.issued[bi]|=issue;return s.bound[bi]!==issue});
   for(let v=1;v<=2;v++)if(s.issued[bi]&v)for(let n=0;n<3;n++){
    const idx=bi*2+v-1;
    if(!(s.votes[idx]&(1<<n))&&(s.p[n]<=b||mode==="ignore-promise")&&!(s.a[n]===b&&s.v[n]!==v)){
     add(s,`deliver ${b}/${v}/${n}`,t=>{t.p[n]=Math.max(s.p[n],b);t.a[n]=b;t.v[n]=v;t.votes[idx]|=1<<n});
    }
   }
   if(s.pending[bi]||(mode==="forget-binding"&&s.bound[bi]))add(s,`crash ${b}`,t=>{t.pending[bi]=0;if(mode==="forget-binding")t.bound[bi]=0});
  }
 }
 return {mode,states:q.length,edges,violation:first};
}
const modes=["correct","minority","ignore-accepted","ignore-promise","early-issue","forget-binding"];
const results=modes.map(verify);
console.log(JSON.stringify(results,null,2));
if(results[0].violation||results.slice(1).some(x=>!x.violation))throw Error('model gate');
