// Bounded abstract authority model; no production or consensus implementation.
// Assumes linearizable, non-rollback authority, atomic effect+receipt and unique session credentials.
// Runtime -1 represents an unprovisioned clone, NOT a clone with stolen credentials.
// Restore overapproximates local snapshot claims. Epoch bound 3 permits two transfers.
function verify(mode="correct") {
  const initial={epoch:1,owner:0,pending:false,online:true,cache:[1,0,0],receipt:[0,0],effects:[0,0]};
  const key=s=>JSON.stringify(s);
  const copy=s=>JSON.parse(key(s));
  const seen=new Set([key(initial)]),q=[initial];
  let transitions=0, violations=0, first=null;
  function step(s,label,mutate) {
    const t=copy(s); const issue=mutate(t);
    transitions++;
    const invalid=issue || t.epoch<s.epoch || t.effects.some((n,i)=>n>1 || (n===1 && !t.receipt[i]) || (n===0 && t.receipt[i]));
    if(invalid){violations++; if(!first) first={label,source:s,target:t,issue}; return;}
    const k=key(t); if(!seen.has(k)){seen.add(k);q.push(t);}
  }
  for(let pos=0;pos<q.length;pos++){
    const s=q[pos];
    step(s,"partition/heal",t=>{t.online=!s.online});
    for(let r=0;r<3;r++){
      for(let e=0;e<=s.epoch;e++) step(s,`restore(${r},${e})`,t=>{t.cache[r]=e;});
      if(s.online&&!s.pending&&s.epoch<3&&r!==s.owner) step(s,`handoff(${r})`,t=>{
        t.epoch=mode==="epoch-regression"?s.epoch-1:s.epoch+1;
        t.owner=r;t.pending=true;
        if(mode==="drop-receipts")t.receipt=[0,0];
      });
      if(s.online&&s.pending&&r===s.owner)step(s,`activate(${r})`,t=>{t.pending=false;t.cache[r]=t.epoch;});
    }
    for(let r=-1;r<3;r++)for(let k=0;k<2;k++)for(let p=1;p<=2;p++){
      step(s,`dispatch(${r},${k},${p})`,t=>{
        const expected=s.online&&!s.pending&&r===s.owner&&s.cache[r]===s.epoch;
        let allowed=expected;
        if(mode==="stale-owner")allowed ||= s.online&&!s.pending&&r>=0&&s.cache[r]>0;
        if(mode==="offline-dispatch")allowed ||= !s.online&&!s.pending&&r===s.owner&&s.cache[r]===s.epoch;
        if(mode==="premature-activation")allowed ||= s.online&&s.pending&&r===s.owner;
        if(mode==="unprovisioned-clone")allowed ||= s.online&&!s.pending&&r===-1;
        if(!allowed)return;
        if(!expected)return "unauthorized dispatch";
        if(s.receipt[k]){
          if(mode==="duplicate-effect"&&s.receipt[k]===p)t.effects[k]++;
          if(mode==="payload-conflict"&&s.receipt[k]!==p)return "conflicting payload accepted";
          return;
        }
        t.receipt[k]=p;t.effects[k]++;
      });
    }
  }
  return {mode,states:seen.size,transitions,violations,first};
}
const modes=["correct","epoch-regression","drop-receipts","stale-owner","offline-dispatch","premature-activation","unprovisioned-clone","duplicate-effect","payload-conflict"];
const results=modes.map(verify);
console.log(JSON.stringify(results,null,2));
if(results[0].violations!==0||results.slice(1).some(r=>!r.violations))throw Error('verification failed');
