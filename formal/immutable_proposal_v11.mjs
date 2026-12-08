// Bounded single-slot proposer model; serialized atomic commits; three ballots, two values.
// Models issued proposal receipts, not quorum validation or actual network dispatch.
function verify(mode="correct"){
 const start={ballot:0,bound:0,phase:0,req:0,val:0,issued:[0,0,0]};
 const key=s=>JSON.stringify(s),q=[start],seen=new Set([key(start)]);
 let transitions=0,violations=0,first=null;
 function add(s,label,f){
  const t=JSON.parse(key(s));const bad=f(t);transitions++;
  if(bad||t.ballot<s.ballot||t.issued.some(x=>x===3)){violations++;first??={label,source:s,target:t};return}
  const k=key(t);if(!seen.has(k)){seen.add(k);q.push(t)}
 }
 for(let i=0;i<q.length;i++){
  const s=q[i];
  if(s.phase===0&&s.ballot<3)add(s,"allocate",t=>{t.ballot++;t.bound=0});
  if(s.phase===0)for(let b=1;b<=3;b++)for(let v=1;v<=2;v++){
   if((b===s.ballot||mode==="stale-binding"&&b<s.ballot)&&(!s.bound||s.bound===v||mode==="overwrite"))
    add(s,`begin(${b},${v})`,t=>{t.phase=1;t.req=b;t.val=v});
  }
  if(s.phase===1)add(s,"commit",t=>{t.bound=s.val;t.phase=2;return s.req!==s.ballot});
  if(s.phase===2||mode==="early-return"&&s.phase===1)add(s,"return",t=>{
   t.issued[s.req-1]|=s.val;t.phase=0;t.req=0;t.val=0;
   return s.phase!==2||s.req!==s.ballot||s.bound!==s.val;
  });
  add(s,"crash",t=>{t.phase=0;t.req=0;t.val=0;if(mode==="forget-binding")t.bound=0});
  if(mode==="rollback"&&s.ballot>0)add(s,"rollback",t=>{t.ballot--;t.bound=0;t.phase=0;t.req=0;t.val=0});
 }
 return {mode,states:seen.size,transitions,violations,first}
}
const modes=["correct","overwrite","early-return","stale-binding","forget-binding","rollback"];
const results=modes.map(verify);
console.log(JSON.stringify(results,null,2));
if(results[0].violations||results.slice(1).some(x=>!x.violations))throw Error('verification gate');
