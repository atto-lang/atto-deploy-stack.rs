// Bounded asynchronous prepare replies: single slot, 3 acceptors, 2 unique ballots.
// Response snapshots are captured at durable prepare and may be used later.
// Non-Byzantine, non-rollback storage except explicit defective variants.
function explore(mutant='correct') {
  const threshold=mutant==='minority'?1:2;
  // Each acceptor: promise, accepted ballot, value (0 absent).
  // Each proposer: collected response per acceptor (null absent), fixed value.
  const initial={a:[[0,0,0],[0,0,0],[0,0,0]],r:[[null,null,null],[null,null,null]],p:[0,0],votes:[0,0]};
  const seen=new Set([JSON.stringify(initial)]),q=[initial];
  const pop=n=>((n&1)!==0)+((n&2)!==0)+((n&4)!==0);
  let edges=0,violations=0,first=null;
  function add(s,label,change){
    const n=structuredClone(s);change(n);edges++;
    if(pop(n.votes[0])>=threshold&&pop(n.votes[1])>=threshold&&n.p[0]!==n.p[1]){
      violations++;first??={label,source:s,target:n};return;
    }
    const key=JSON.stringify(n);if(!seen.has(key)){seen.add(key);q.push(n);}
  }
  for(let k=0;k<q.length;k++){
    const s=q[k];
    for(let i=0;i<2;i++){
      const ballot=i+1;
      if(!s.p[i]){
        for(let j=0;j<3;j++)if(s.r[i][j]===null && s.a[j][0]<=ballot){
          add(s,`prepare ${ballot} at ${j}`,n=>{n.a[j][0]=ballot;n.r[i][j]=s.a[j].slice(1);});
        }
        const received=s.r[i].filter(x=>x!==null);
        if(received.length>=threshold){
          let highest=0,chosen=ballot;
          for(const [b,v] of received)if(b>highest){highest=b;chosen=v;}
          if(mutant==='ignore-accepted')chosen=ballot;
          add(s,`choose ${ballot}`,n=>{n.p[i]=chosen;});
        }
      }
      if(s.p[i])for(let j=0;j<3;j++)if(!(s.votes[i]&(1<<j))&&(s.a[j][0]<=ballot||mutant==='ignore-promise')){
        add(s,`accept ${ballot} at ${j}`,n=>{
          n.a[j]=[Math.max(s.a[j][0],ballot),ballot,s.p[i]];n.votes[i]|=1<<j;
        });
      }
    }
    if(mutant==='rollback-promise'||mutant==='rollback-accepted')for(let j=0;j<3;j++){
      if(mutant==='rollback-promise'&&s.a[j][0])add(s,`lose promise ${j}`,n=>{n.a[j][0]=0;});
      if(mutant==='rollback-accepted'&&s.a[j][1])add(s,`lose accepted ${j}`,n=>{n.a[j][1]=0;n.a[j][2]=0;});
    }
  }
  return {mutant,states:q.length,edges,violations,first};
}
const results=['correct','minority','ignore-accepted','ignore-promise','rollback-promise','rollback-accepted'].map(explore);
for(const {mutant,states,edges,violations,first} of results)console.log(JSON.stringify({mutant,states,edges,violations,first:first?.label}));
if(results[0].violations||results.slice(1).some(r=>!r.violations))throw Error('agreement verification failed');
