// Independent bounded syntactic wire reference vs positional oracle. No authentication claims.
function verify(){
 const validBallot=b=>b>>16n!==0n&&(b&65535n)!==0n;
 const read=(x,o)=>x.slice(o,o+8).reduce((n,v)=>(n<<8n)|BigInt(v),0n);
 const nonzero=x=>x.some(v=>v!==0);
 function decode(x,mode="correct"){
  if(x.length<5||x.length>173||x[0]!==65||x[1]!==84||x[2]!==81||x[3]!==49)return false;
  let o=5;function take(n){if(o+n>x.length)throw 0;const v=x.slice(o,o+n);o+=n;return v}
  function id(){if(!nonzero(take(16))&&mode!=="nil-id")throw 0}
  function ballot(){const b=read(take(8),0);if(!validBallot(b)&&mode!=="bad-ballot")throw 0;return b}
  try{
   id();
   switch(x[4]){
    case 1:take(32);ballot();break;
    case 2:{id();const b=ballot(),flag=take(1)[0];if(flag===1){const p=ballot();if(p>b&&mode!=="future")throw 0;take(32)}else if(flag!==0&&mode!=="bad-flag")throw 0;break}
    case 3:take(32);ballot();take(32);break;
    case 4:take(32);id();ballot();take(32);break;
    default:return false;
   }
   take(64);return o===x.length||mode==="trailing";
  }catch{return false}
 }
 function oracle(x){
  if(x.length<5||x[0]!==65||x[1]!==84||x[2]!==81||x[3]!==49||!nonzero(x.slice(5,21)))return false;
  const k=x[4],n=k===1?125:k===2?(x[45]===0?110:x[45]===1?150:-1):k===3?157:k===4?173:-1;
  if(x.length!==n)return false;
  if(k===2&&!nonzero(x.slice(21,37))||k===4&&!nonzero(x.slice(53,69)))return false;
  const b=read(x,k===2?37:k===4?69:53);
  return validBallot(b)&&(k!==2||x[45]===0||(validBallot(read(x,46))&&read(x,46)<=b));
 }
 function frame(k,b,flag=0){
  const a=[65,84,81,49,k,...Array(16).fill(9)];
  const u64=n=>Array.from({length:8},(_,i)=>Number(n>>BigInt(56-i*8)&255n));
  if(k!==2)a.push(...Array(32).fill(7));
  if(k===2||k===4)a.push(...Array(16).fill(1));
  a.push(...u64(b));
  if(k===2){a.push(flag);if(flag===1)a.push(...u64(65537n),...Array(32).fill(8))}
  if(k>=3)a.push(...Array(32).fill(8));
  a.push(...Array(64).fill(3));return a;
 }
 const modes=["nil-id","bad-ballot","future","bad-flag","trailing"],mutants=Object.fromEntries(modes.map(m=>[m,0]));let cases=0,admitted=0;
 function check(x){const expected=oracle(x);if(decode(x)!==expected)throw Error("oracle mismatch");cases++;admitted+=+expected;for(const m of modes)if(decode(x,m)!==expected)mutants[m]++}
 for(const [k,flag] of [[1,0],[2,0],[2,1],[3,0],[4,0]])for(const b of [65537n,131073n,9223372036854775809n,18446744073709551615n]){
  const f=frame(k,b,flag);check(f);
  for(let i=0;i<f.length;i++){check(f.slice(0,i));for(const v of [0,1,2,127,128,255]){const x=f.slice();x[i]=v;check(x)}}
  for(let n=1;n<=5;n++)check([...f,...Array(n).fill(0)]);
  for(const o of [5,k===2?21:53]){const x=f.slice();x.fill(0,o,o+16);check(x)}
  for(const z of [0n,1n,65536n])check(frame(k,z,flag));
 }
 // Future accepted ballot and invalid presence with otherwise canonical lengths.
 let x=frame(2,65537n,1);x[51]=2;check(x);
 x=frame(2,65537n,0);x[45]=2;check(x);
 if(Object.values(mutants).some(n=>!n))throw Error("mutation gate "+JSON.stringify(mutants));
 return {cases,admitted,rejected:cases-admitted,mutants};
}
console.log(JSON.stringify(verify()));
