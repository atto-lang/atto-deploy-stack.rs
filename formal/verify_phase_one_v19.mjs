// Independent scalar phase-one contract reference; not Rust or guest qualification.
function verify(){
 const B=131073n,D=9, members=[1,2,3],fresh=9;
 const validBallot=b=>b>0n&&(b>>16n)>0n&&(b&65535n)!==0n;
 function select(rows,mode="correct"){
  if(rows.length<2&&mode!=="minority"||rows.length>3)return null;
  const seen=new Set(),accepted=new Map();
  for(const r of rows){
   if(r.domain!==D&&mode!=="wrong-domain"||r.ballot!==B||!members.includes(r.member)||seen.has(r.member)&&mode!=="duplicate"||!r.auth&&mode!=="ignore-auth")return null;
   seen.add(r.member);
   if(r.a!==null){
    if(!validBallot(r.a.b)||r.a.b>B)return null;
    if(accepted.has(r.a.b)&&accepted.get(r.a.b)!==r.a.v&&mode!=="ignore-conflict")return null;
    accepted.set(r.a.b,r.a.v);
   }
  }
  if(mode==="ignore-accepted"||accepted.size===0)return fresh;
  return accepted.get([...accepted.keys()].reduce((a,b)=>a>b?a:b));
 }
 function oracle(rows){
  if(rows.length<2||rows.length>3||new Set(rows.map(r=>r.member)).size!==rows.length)return null;
  if(rows.some(r=>r.domain!==D||r.ballot!==B||!members.includes(r.member)||!r.auth))return null;
  const a=rows.flatMap(r=>r.a===null?[]:[r.a]);
  if(a.some(r=>r.b<65537n||r.b>B||r.b%65536n===0n))return null;
  if(a.some(x=>a.some(y=>x.b===y.b&&x.v!==y.v)))return null;
  a.sort((x,y)=>x.b>y.b?-1:x.b<y.b?1:0);
  return a[0]?.v??fresh;
 }
 const make=(member,a=null,domain=D,ballot=B,auth=true)=>({member,a,domain,ballot,auth});
 const values=[null,...[0n,1n,65536n,65537n,65538n,B,B+1n,18446744073709551615n].flatMap(b=>[1,2].map(v=>({b,v})))];
 const pool=[...members.flatMap(m=>values.map(a=>make(m,a))),make(4),make(1,null,8),make(2,null,D,B-1n),make(3,null,D,B,false)];
 const modes=["minority","wrong-domain","duplicate","ignore-auth","ignore-conflict","ignore-accepted"],failures=Object.fromEntries(modes.map(m=>[m,0]));
 let cases=0,passed=0,rejected=0;
 function check(rows){const expected=oracle(rows),actual=select(rows);cases++;if(actual!==expected)throw Error("differential mismatch");if(actual===null)rejected++;else passed++;for(const m of modes)if(select(rows,m)!==expected)failures[m]++}
 check([]);for(const a of pool){check([a]);for(const b of pool){check([a,b]);for(const c of pool)check([a,b,c]);}}
 if(Object.values(failures).some(n=>!n))throw Error("negative control escaped");
 return {cases,passed,rejected,failures};
}
console.log(JSON.stringify(verify()));
