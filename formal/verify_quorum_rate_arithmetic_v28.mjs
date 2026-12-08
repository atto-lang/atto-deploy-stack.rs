// Independent fixed-point token bucket vs historical suffix-bound oracle.
function verify(){
 const SCALE=1000000000n;
 const budgets=[[1n,1n],[1n,3n],[7n,2n],[1000000000n,1000000000n]];
 const deltas=[0n,1n,999999999n,1000000000n,1000000001n,18446744073709551615n];
 let cases=0,admitted=0;
 for(const [burst,rate] of budgets){
  const cap=burst*SCALE;
  function explore(credit,last,events,depth){
   if(depth===5)return;
   for(const dt of deltas){
    const now=last+dt;
    let actual=credit+dt*rate; if(actual>cap)actual=cap;
    // Independent suffix bound: credit is capacity minus charged tokens
    // plus refill since each possible saturation boundary.
    let oracle=cap;
    for(let j=0;j<=events.length;j++){
     const boundary=j===0?0n:events[j-1].time;
     let used=0n;
     for(let k=j;k<events.length;k++)used+=events[k].spent;
     // At a post-charge boundary, include that boundary's charge.
     if(j>0)used+=events[j-1].spent;
     const bound=cap+(now-boundary)*rate-used;
     if(bound<oracle)oracle=bound;
    }
    if(actual!==oracle)throw Error("arithmetic mismatch");
    const ok=actual>=SCALE;cases++;if(ok)admitted++;
    explore(actual-(ok?SCALE:0n),now,[...events,{time:now,spent:ok?SCALE:0n}],depth+1);
   }
  }
  explore(cap,0n,[],0);
 }
 return {cases,admitted,rejected:cases-admitted};
}
console.log(JSON.stringify(verify()));
