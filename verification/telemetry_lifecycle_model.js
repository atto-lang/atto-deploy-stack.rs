// Sequential abstract lifecycle/retry model; not a proof of asynchronous Rust or atomics.
function verify(){
  let histories=0, transitions=0;
  for(let h=0;h<8**6;h++){
    let code=h,ring=[],collector=[],acked=[],accepted=[],closed=false,connected=true,now=0,deadline=0,failures=0,blocked=false,flight=false,attempts=0;
    const delay=n=>Math.min(30000,250*2**Math.min(Math.max(0,n-1),7));
    for(let step=0;step<6;step++){
      const op=code%8;code=Math.floor(code/8);
      const before=JSON.stringify([ring,collector,acked,accepted]);
      if(op===0&&!closed&&connected&&ring.length<2){ring.push(step);accepted.push(step)}
      if(op===1){closed=true}
      if(op===2){connected=false}
      if(op===3&&connected&&ring.length&&collector.length<2)collector.push(ring.shift());
      if(op===4&&!blocked&&!flight&&collector.length&&now>=deadline){flight=true;failures++;deadline=now+10000+delay(failures);attempts++}
      if(op===5&&flight){flight=false;deadline=now+delay(failures)}
      if(op===6&&flight){flight=false;acked.push(collector.shift());deadline=0;failures=0}
      if(op===7){flight=false;now+=250}
      if(ring.length>2||collector.length>2||JSON.stringify(accepted)!==JSON.stringify([...acked,...collector,...ring]))throw Error("conservation");
      if((op===1||op===2||op===4||op===5||op===7)&&before!==JSON.stringify([ring,collector,acked,accepted]))throw Error("control mutation");
      if(deadline>now+40000)throw Error("unbounded cooldown");
      if(closed&&ring.length===0&&accepted.length!==acked.length+collector.length)throw Error("premature completion");
      transitions++;
    }
    histories++;
  }
  return {histories,transitions};
}
console.log(JSON.stringify(verify()));
