// Abstract single-authority controller model. Stop acknowledgements are trusted physical cleanup evidence.
function verifyCapacityFence(){
 const group=[0,0,1],MAX=2,initial={term:1,slots:[0,1,2].map(()=>({e:0,p:0}))};
 const used=(s,g)=>s.slots.filter((x,i)=>x.p!==0&&(g===undefined||group[i]===g)).length;
 const actions=[{op:"takeover",t:1},{op:"takeover",t:2}];
 for(const op of ["allocate","start_ack","retire","stop_ack"])for(const i of [0,1,2])for(const t of [1,2])for(const e of [0,1,2])actions.push({op,i,t,e});
 function step(s,a,cap,m=""){
  if(a.t!==s.term&&m!=="staleTerm")return s;
  if(a.op==="takeover")return s.term<MAX?{...s,term:s.term+1}:s;
  const {i,e,op}=a,x=s.slots[i];
  if(e!==x.e&&m!=="staleSlot")return s;
  let y=x;
  if(op==="allocate"&&x.p===0&&x.e<MAX&&(m==="noGlobal"||used(s)<cap)&&(m==="noGroup"||used(s,group[i])<1))y={e:x.e+1,p:1};
  if(op==="start_ack"&&x.p===1)y={...x,p:2};
  if(op==="retire"&&(x.p===1||x.p===2))y={...x,p:m==="earlyRelease"?0:3};
  if(op==="stop_ack"&&x.p===3)y={...x,p:0};
  return y===x?s:{...s,slots:s.slots.map((v,j)=>j===i?y:v)};
 }
 const key=JSON.stringify,mutants={staleTerm:0,staleSlot:0,noGlobal:0,noGroup:0,earlyRelease:0};
 const results=[];
 for(const cap of [1,2]){
 const seen=new Set([key(initial)]),q=[initial];let cases=0,changes=0;
 for(let k=0;k<q.length;k++)for(const a of actions){
  const s=q[k],n=step(s,a,cap),changed=key(s)!==key(n);
  if(used(n)>cap||used(n,0)>1||used(n,1)>1)throw Error("capacity");
  if(a.t!==s.term&&changed)throw Error("stale term");
  if(a.op!=="takeover"&&a.e!==s.slots[a.i].e&&changed)throw Error("stale slot");
  if(a.op==="retire"&&changed&&used(s)!==used(n))throw Error("retire freed capacity");
  if(a.op==="allocate"&&changed&&n.slots[a.i].e!==s.slots[a.i].e+1)throw Error("epoch");
  if(a.op==="stop_ack"&&changed&&used(n)!==used(s)-1)throw Error("stop ack");
  cases++;changes+=Number(changed);
  for(const m of Object.keys(mutants))if(key(step(s,a,cap,m))!==key(n))mutants[m]++;
  const h=key(n);if(!seen.has(h)){seen.add(h);q.push(n);}
 }
 results.push({cap,states:q.length,cases,changes});
 }
 if(Object.values(mutants).some(x=>x===0))throw Error("negative control escaped");
 return {results,mutants};
}
console.log(JSON.stringify(verifyCapacityFence()));
