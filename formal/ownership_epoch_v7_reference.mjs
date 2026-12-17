// Independent sequential executable reference, not production Rust.
// Assumes authenticated claim identity, linearizable authority, atomic effect+receipt.
// No protection for stolen/cloned valid credentials is claimed.
function referenceSuite() {
  const assert=(b,msg)=>{if(!b)throw Error(msg)};
  // In-memory sequential reference: one atomic authority transaction, not a consensus implementation.
  class Authority {
    constructor(){this.epoch=1;this.owner="A";this.ready=true;this.online=true;this.receipts=new Map;this.effects=0;}
    transfer(owner){if(!this.online||!this.ready||owner===this.owner||!["A","B","C"].includes(owner)||this.epoch>=Number.MAX_SAFE_INTEGER)return null;this.epoch++;this.owner=owner;this.ready=false;return {owner,epoch:this.epoch};}
    activate(claim){if(!this.online||this.ready||claim.owner!==this.owner||claim.epoch!==this.epoch)return false;this.ready=true;return true;}
    dispatch(claim,key,payload){if(!this.online||!this.ready||claim.owner!==this.owner||claim.epoch!==this.epoch)return {status:"FENCED"};if(this.receipts.has(key)){const old=this.receipts.get(key);return old.payload===payload?{status:"REPLAY",receipt:old.receipt}:{status:"CONFLICT"};} const receipt=++this.effects;this.receipts.set(key,{payload,receipt});return {status:"EXECUTED",receipt};}
  }
  const A={owner:"A",epoch:1};
  const cases=[
    ["first-execution",a=>{assert(a.dispatch(A,"k","x").status==="EXECUTED"&&a.effects===1,"initial effect")}],
    ["same-payload-retry",a=>{const x=a.dispatch(A,"k","x"),y=a.dispatch(A,"k","x");assert(y.status==="REPLAY"&&x.receipt===y.receipt&&a.effects===1,"retry")}],
    ["conflicting-payload",a=>{a.dispatch(A,"k","x");assert(a.dispatch(A,"k","y").status==="CONFLICT"&&a.effects===1,"conflict")}],
    ["source-fenced-before-activation",a=>{a.transfer("B");assert(a.dispatch(A,"k","x").status==="FENCED"&&a.effects===0,"source fence")}],
    ["destination-pending",a=>{const b=a.transfer("B");assert(a.dispatch(b,"k","x").status==="FENCED"&&a.effects===0,"pending")}],
    ["wrong-epoch-activation",a=>{a.transfer("B");assert(!a.activate({owner:"B",epoch:1})&&!a.ready,"epoch")}],
    ["wrong-owner-activation",a=>{const b=a.transfer("B");assert(!a.activate({owner:"C",epoch:b.epoch})&&!a.ready,"owner")}],
    ["cross-owner-receipt",a=>{const x=a.dispatch(A,"k","x"),b=a.transfer("B");assert(a.activate(b),"activate");const y=a.dispatch(b,"k","x");assert(y.status==="REPLAY"&&x.receipt===y.receipt&&a.effects===1,"cross owner")}],
    ["two-hop-receipt",a=>{const x=a.dispatch(A,"k","x"),b=a.transfer("B");a.activate(b);const c=a.transfer("C");a.activate(c);const y=a.dispatch(c,"k","x");assert(c.epoch===3&&y.status==="REPLAY"&&x.receipt===y.receipt&&a.effects===1,"two hops")}],
    ["rollback-source",a=>{const b=a.transfer("B");a.activate(b);assert(a.dispatch(A,"k","x").status==="FENCED"&&a.effects===0,"stale snapshot")}],
    ["unprovisioned-clone",a=>{assert(a.dispatch({owner:"clone",epoch:1},"k","x").status==="FENCED"&&a.effects===0,"clone")}],
    ["partition-fail-closed",a=>{a.online=false;assert(a.dispatch(A,"k","x").status==="FENCED"&&a.transfer("B")===null&&a.effects===0,"partition");a.online=true;assert(a.dispatch(A,"k","x").status==="EXECUTED","heal")}],
    ["replayed-activation",a=>{const b=a.transfer("B");a.activate(b);const c=a.transfer("C");assert(!a.activate(b)&&a.activate(c)&&a.owner==="C","activation replay")}],
    ["epoch-exhaustion",a=>{a.epoch=Number.MAX_SAFE_INTEGER;assert(a.transfer("B")===null&&a.epoch===Number.MAX_SAFE_INTEGER&&a.owner==="A","overflow")}]
  ];
  return cases.map(([id,test])=>{test(new Authority);return {id,status:"PASS"};});
}
console.log(JSON.stringify(referenceSuite(),null,2));
