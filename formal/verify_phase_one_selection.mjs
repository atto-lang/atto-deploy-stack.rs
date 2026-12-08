// Independent bounded phase-one selection model, not Rust refinement.
function verify(){
 const vals=[null,[0,1],[1,1],[1,2],[2,1],[2,2],[3,1],[4,2]];
 const replies=[];for(let id=0;id<4;id++)for(let auth=0;auth<2;auth++)for(let scope=0;scope<2;scope++)for(let promised=0;promised<2;promised++)for(const prior of vals)replies.push({id,auth,scope,promised,prior});
 const gate=(rs,mut="")=>{
  if(rs.length<2||rs.length>3)return -1;
  let seen=new Set(), accepted=new Map();
  for(const r of rs){
   if((!r.auth&&mut!=="auth")||(!r.scope&&mut!=="scope")||(!r.promised&&mut!=="promise")||(r.id===0&&mut!=="member")||(seen.has(r.id)&&mut!=="duplicate"))return -1;
   seen.add(r.id);
   if(r.prior){const [b,v]=r.prior;if((b<1||b>3)&&mut!=="range")return -1;if(accepted.has(b)&&accepted.get(b)!==v&&mut!=="conflict")return -1;accepted.set(b,v)}
  }
  return accepted.size?accepted.get(mut==="lowest"?Math.min(...accepted.keys()):Math.max(...accepted.keys())):3;
 };
 let cases=0,accepted=0;const controls=Object.fromEntries(["auth","scope","promise","member","duplicate","range","conflict","lowest"].map(x=>[x,0]));
 function check(rs){
  let expected=-1;
  if(rs.length>=2&&rs.length<=3&&new Set(rs.map(r=>r.id)).size===rs.length&&rs.every(r=>r.id>0&&r.auth&&r.scope&&r.promised&&(!r.prior||(r.prior[0]>=1&&r.prior[0]<=3)))){
   const ps=rs.filter(r=>r.prior).map(r=>r.prior).sort((a,b)=>b[0]-a[0]);
   if(!ps.some((p,i)=>i>0&&p[0]===ps[i-1][0]&&p[1]!==ps[i-1][1]))expected=ps.length?ps[0][1]:3;
  }
  let actual=gate(rs);if(actual!==expected)throw Error("selection mismatch");cases++;accepted+=Number(actual!==-1);
  for(const m of Object.keys(controls))controls[m]+=Number(gate(rs,m)!==expected);
 }
 check([]);for(const a of replies){check([a]);for(const b of replies)check([a,b])}
 const valid=replies.filter(r=>r.id>0&&r.auth&&r.scope&&r.promised&&(!r.prior||r.prior[0]>=1&&r.prior[0]<=3));
 for(const a of valid)for(const b of valid)for(const c of valid)check([a,b,c]);
 if(Object.values(controls).some(n=>!n))throw Error("missing negative control");
 return {cases,accepted,rejected:cases-accepted,controls};
}
console.log(JSON.stringify(verify()));
