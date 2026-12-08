// Bounded scope/transaction model. Single acceptor, two ballots, two values, serialized atomic commits.
// Scope changes only while idle; does not model rollback, hostile filesystem or authentication.
function verify(mode="correct") {
 const initial={scope:0,promise:0,accepted:0,value:0,stage:0,b:0,v:0,wire:0,preP:0,preA:0,preV:0,valid:false};
 const key=JSON.stringify,q=[initial],seen=new Set([key(initial)]);
 let edges=0,violations=0,first=null;
 function add(s,label,mutate) {
  const t={...s};const bad=mutate(t);edges++;
  if(bad||t.promise<s.promise||t.accepted>t.promise){violations++;first??={label,source:s,target:t};return;}
  const k=key(t);if(!seen.has(k)){seen.add(k);q.push(t);}
 }
 function reset(t){Object.assign(t,{stage:0,b:0,v:0,wire:0,preP:0,preA:0,preV:0,valid:false});}
 for(let i=0;i<q.length;i++){
  const s=q[i];
  if(s.stage===0){
   for(let scope=0;scope<8;scope++)add(s,`stored scope ${scope}`,t=>{t.scope=scope;});
   for(let wire=0;wire<4;wire++)for(let b=1;b<=2;b++)for(let v=0;v<=2;v++){
    if((s.scope!==0&&mode!=="ignore-stored")||(wire!==0&&mode!=="ignore-wire")||b<s.promise||(v&&s.accepted===b&&s.value!==v))continue;
    add(s,`begin ${wire}/${b}/${v}`,t=>{Object.assign(t,{stage:1,b,v,wire,preP:s.promise,preA:s.accepted,preV:s.value,valid:s.scope===0&&wire===0});});
   }
  }
  if(s.stage===1)add(s,"commit",t=>{t.promise=s.b;if(s.v){t.accepted=s.b;t.value=s.v;}t.stage=2;return !s.valid;});
  if(s.stage===2||(mode==="early-reply"&&s.stage===1))add(s,"reply",t=>{
   const good=s.stage===2&&s.valid&&s.promise===s.b;
   const snapshot=s.v? s.accepted : s.preA;
   const value=s.v? s.value : s.preV;
   const reported=mode==="forget-history"?0:snapshot;
   const reportedValue=mode==="forget-history"?0:value;
   const bad=!good||reported!==snapshot||reportedValue!==value;
   reset(t);return bad;
  });
  if(s.stage!==0)add(s,"crash",t=>{reset(t)});
 }
 return {mode,states:q.length,edges,violations,first};
}
const modes=["correct","ignore-stored","ignore-wire","early-reply","forget-history"];
const results=modes.map(verify);
console.log(JSON.stringify(results,null,2));
if(results[0].violations||results.slice(1).some(r=>!r.violations))throw Error('model gate');
