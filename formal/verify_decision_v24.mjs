// Bounded certificate admission model; auth is symbolic, not a cryptographic proof.
function verify(){
 const pool=[1,2,3].flatMap(member=>[0,1].flatMap(domain=>[0,1].flatMap(roster=>[1,2].flatMap(ballot=>[1,2].flatMap(value=>[true,false].map(auth=>({member,domain,roster,ballot,value,auth})))))));
 pool.push({member:4,domain:0,roster:0,ballot:1,value:1,auth:true});
 const modes=["duplicate","minority","domain","roster","ballot","value","auth","unknown"],mutants=Object.fromEntries(modes.map(m=>[m,0]));
 function select(rows,mode="correct"){
  if(rows.length<(mode==="minority"?1:2)||rows.length>3)return false;
  const seen=new Set();
  for(const r of rows){
   if(r.domain!==0&&mode!=="domain"||r.roster!==0&&mode!=="roster"||r.ballot!==1&&mode!=="ballot"||r.value!==1&&mode!=="value"||!r.auth&&mode!=="auth"||r.member>3&&mode!=="unknown"||seen.has(r.member)&&mode!=="duplicate")return false;
   seen.add(r.member);
  }
  return true;
 }
 function oracle(rows){
  const valid=rows.filter(r=>r.member>=1&&r.member<=3&&r.domain===0&&r.roster===0&&r.ballot===1&&r.value===1&&r.auth);
  return rows.length>=2&&rows.length<=3&&valid.length===rows.length&&new Set(valid.map(r=>r.member)).size===rows.length;
 }
 let cases=0,admitted=0;
 function check(rows){
  const expected=oracle(rows);if(select(rows)!==expected)throw Error("oracle mismatch");cases++;admitted+=Number(expected);
  for(const m of modes)if(select(rows,m)!==expected)mutants[m]++;
 }
 check([]);for(const a of pool){check([a]);for(const b of pool){check([a,b]);for(const c of pool)check([a,b,c]);}}
 if(Object.values(mutants).some(x=>!x))throw Error("mutation gate");
 return {cases,admitted,rejected:cases-admitted,mutants};
}
console.log(JSON.stringify(verify()));
