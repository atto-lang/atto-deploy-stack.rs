// Bounded abstract actor query admission model; not URL parser or Rust refinement.
function verifyActorQuery(){
 const sorts=["retained_bytes","cpu_time_ns","mailbox_bytes","recent","","unknown"];
 let cases=0,admitted=0;const mutants={boot:0,limit:0,cursor:0,sort:0};
 for(const boot of [0,1,2])for(const limit of [0,1,100,500,501,65535])for(const cursor of [null,0,1,1024,1025,4096])for(const sort of sorts){
 const gates={boot:boot!==0,limit:limit>=1&&limit<=500,cursor:cursor===null||cursor<=1024,sort:sorts.slice(0,4).includes(sort)};
 const actual=Object.values(gates).every(Boolean);
 const expected=boot>0&&[1,100,500].includes(limit)&&[null,0,1,1024].includes(cursor)&&sorts.indexOf(sort)<4;
 if(actual!==expected)throw Error("admission mismatch");cases++;admitted+=Number(actual);
 for(const key of Object.keys(mutants))if(!actual&&Object.entries(gates).every(([k,v])=>k===key||v))mutants[key]++;
 }
 if(Object.values(mutants).some(n=>!n))throw Error("undetected control");return {cases,admitted,rejected:cases-admitted,mutants};
}
console.log(JSON.stringify(verifyActorQuery()));
