// Bounded abstract stream admission; reduced 3-byte limit and 4-tick deadline. Symbolic authentication, no real socket timing proof.
function verify(mode="correct"){
 const q=[{phase:0,n:0,read:0,age:0,closed:false,accepted:0}],seen=new Set([JSON.stringify(q[0])]);let transitions=0,violations=0;
 const MAX=3, DEADLINE=4;
 function add(s,action,mutate){const t={...s};const bad=mutate(t);transitions++;if(bad||t.read>MAX||s.closed&&!t.closed||t.accepted>s.accepted+1){violations++;return}const k=JSON.stringify(t);if(!seen.has(k)){seen.add(k);q.push(t)}}
 for(let i=0;i<q.length;i++){const s=q[i];if(s.closed)continue;
 if(s.phase===0)for(let n=0;n<=4;n++)add(s,"prefix",t=>{if(n<1||n>MAX){if(mode==="oversize") {t.phase=1;t.n=n;return true;}t.closed=true;}else{t.phase=1;t.n=n;t.read=0;}});
 if(s.phase===1&&s.read<s.n)add(s,"data",t=>{t.read++;if(mode==="reset-deadline")t.age=0;return mode==="reset-deadline"&&s.age>0});
 if(s.phase===1&&s.read===s.n){for(const auth of [false,true])add(s,"dispatch",t=>{if(!auth&&mode!=="ignore-auth"){t.closed=true;return;}t.accepted=Math.min(2,s.accepted+1);t.phase=0;t.n=0;t.read=0;t.age=0;return !auth})}
 if(s.phase===1&&s.read<s.n&&mode==="partial-dispatch")add(s,"partial",t=>{t.accepted++;return true});
 add(s,"tick",t=>{t.age++;if(t.age>=DEADLINE)t.closed=true});
 add(s,"cancel",t=>{if(mode==="cancel-resync"){t.phase=0;t.n=0;t.read=0;t.age=0;return s.phase!==0;}t.closed=true;});
 add(s,"eof",t=>{t.closed=true;});
 }
 return {mode,states:q.length,transitions,violations}
}
const modes=["correct","oversize","reset-deadline","ignore-auth","partial-dispatch","cancel-resync"];
const results=modes.map(verify);
console.log(JSON.stringify(results,null,2));
if(results[0].violations||results.slice(1).some(x=>!x.violations))throw Error('gate');
