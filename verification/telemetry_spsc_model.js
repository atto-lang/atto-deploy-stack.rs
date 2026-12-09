// Sequentially consistent interleaving abstraction; not a Rust weak-memory proof.
function verify(capacity, total, mutant) {
  const n=capacity+1;
  const pOps=mutant==="early-publish"?["check","a","publish","b"]:["check","a","b","publish"];
  const cOps=["check","a","b","release"];
  const init={h:0,t:0,p:0,c:0,pp:0,cp:0,pi:0,ci:0,a:-1,b:-1,slots:Array.from({length:n},()=>[-1,-1])};
  const key=s=>JSON.stringify(s);
  const queue=[init], seen=new Set([key(init)]);
  let edges=0, complete=0;
  for(let i=0;i<queue.length;i++){
    const s=queue[i];
    if(s.p===total&&s.c===total){complete++;continue}
    for(const side of ["producer","consumer"]){
      const producer=side==="producer";
      if(producer?s.p===total:s.c===total)continue;
      const op=producer?pOps[s.pp]:cOps[s.cp];
      const next=x=>(x+1)%n;
      if(op==="check"&&(producer?(mutant!=="ignore-full"&&next(s.t)===s.h):s.h===s.t))continue;
      const x=JSON.parse(JSON.stringify(s));
      if(producer){
        if(op==="check")x.pi=x.t;
        if(op==="a")x.slots[x.pi][0]=x.p;
        if(op==="b")x.slots[x.pi][1]=1000+x.p;
        if(op==="publish")x.t=next(x.t);
        x.pp++;
        if(x.pp===4){x.pp=0;x.p++}
      }else{
        if(op==="check"){x.ci=x.h;x.a=-1;x.b=-1}
        if(op==="a")x.a=x.slots[x.ci][0];
        if(op==="b")x.b=x.slots[x.ci][1];
        if(op==="release")x.h=next(x.h);
        x.cp++;
        if(x.cp===4){
          if(x.a!==x.c||x.b!==1000+x.c)return {violation:true,states:seen.size,edges:edges+1,expected:x.c,actual:[x.a,x.b]};
          x.cp=0;x.c++;
        }
      }
      edges++;
      const k=key(x);
      if(!seen.has(k)){seen.add(k);queue.push(x)}
    }
  }
  return {violation:false,states:seen.size,edges,complete};
}
function run(){
  const results=[];
  for(const c of [1,2,3]) {
    const v=verify(c,6,"none");
    if(v.violation||!v.complete)throw Error("reference failed");
    results.push({capacity:c,...v});
  }
  for(const mutant of ["early-publish","ignore-full"]){
    const v=verify(1,6,mutant);
    if(!v.violation)throw Error("mutant survived: "+mutant);
    results.push({mutant,...v});
  }
  return results;
}
console.log(JSON.stringify(run(),null,2));
