// Bounded independent recovery publication policy, not Rust refinement.
function verifyRecovery(){
 const max=9223372036854775807n;
 const wires=["","0","1","2","01","+1","-1"," 1","1\n","1e3","١","9007199254740993","9223372036854775807","9223372036854775808","18446744073709551615"];
 const names=["auth","https","process","boot","key","kind","target","fingerprint","receipt","version"];
 let cases=0,accepted=0;const controls=Object.fromEntries([...names,"timestamp","status"].map(k=>[k,0]));
 for(let mask=0;mask<1024;mask++)for(const wire of wires)for(const status of ["pending","accepted","failed"]){
  const gates=Object.fromEntries(names.map((x,i)=>[x,Boolean(mask&(1<<i))]));
  const digits=/^[1-9][0-9]{0,18}$/.test(wire)&&!wire.endsWith("\n");
  const valid=digits&&BigInt(wire)<=max;
  const actual=Object.values(gates).every(Boolean)&&valid&&status==="pending";
  const expected=mask===1023&&["1","2","9007199254740993","9223372036854775807"].includes(wire)&&status==="pending";
  if(actual!==expected)throw Error("recovery mismatch");
  cases++;accepted+=Number(actual);
  const all={...gates,timestamp:valid,status:status==="pending"};
  for(const k of Object.keys(controls))if(!actual&&Object.entries(all).every(([name,pass])=>name===k||pass))controls[k]++;
 }
 if(Object.values(controls).some(n=>n===0))throw Error("undetected control");
 return {cases,accepted,rejected:cases-accepted,controls};
}
console.log(JSON.stringify(verifyRecovery()));
