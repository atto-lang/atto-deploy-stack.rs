// Bounded structural encoding and quorum-intersection checks, not cryptographic collision proof.
function verify() {
 const enc=(n,len)=>n.toString(16).padStart(len*2,"0");
 const id=n=>enc(BigInt(n),16);
 const roster=(domain,ids)=>{if(!domain||!ids.length||ids.length>255||ids.includes(0)||new Set(ids).size!==ids.length)return null;return id(domain)+enc(BigInt(ids.length),2)+ids.map(id).sort().join("")};
 const sets=[];for(let mask=1;mask<32;mask++)sets.push([1,2,3,4,5].filter((_,i)=>mask&(1<<i)));
 const permutations=a=>a.length===0?[[]]:a.flatMap((x,i)=>permutations(a.filter((_,j)=>j!==i)).map(p=>[x,...p]));
 let permutationsChecked=0,substitutions=0,quorumPairs=0,minorityPairs=0,crossRosterDisjoint=0;
 const keys=new Map();
 for(let d=1;d<=2;d++)for(const set of sets){
  const key=roster(d,set);if(keys.has(key))throw Error("encoding collision");keys.set(key,{d,set});
  for(const p of permutations(set)){if(roster(d,p)!==key)throw Error("permutation");permutationsChecked++}
  for(const other of sets){if(roster(d,other)===key&&other!==set)throw Error("substitution");if(other!==set)substitutions++}
  const subsets=sets.filter(s=>s.every(x=>set.includes(x)));
  const q=subsets.filter(s=>s.length>set.length/2);
  for(const a of q)for(const b of q){quorumPairs++;if(!a.some(x=>b.includes(x)))throw Error("disjoint majority")}
  for(const a of subsets)for(const b of subsets)if(a.length>=Math.floor(set.length/2)&&b.length>=Math.floor(set.length/2)&&!a.some(x=>b.includes(x)))minorityPairs++;
 }
 for(const a of sets)for(const b of sets)if(roster(1,a)!==roster(1,b))for(const q1 of sets.filter(s=>s.length>a.length/2&&s.every(x=>a.includes(x))))for(const q2 of sets.filter(s=>s.length>b.length/2&&s.every(x=>b.includes(x))))if(!q1.some(x=>q2.includes(x)))crossRosterDisjoint++;
 if(!minorityPairs||!crossRosterDisjoint)throw Error("negative controls");
 return {canonicalRosters:keys.size,permutationsChecked,substitutions,quorumPairs,minorityPairs,crossRosterDisjoint};
}
console.log(JSON.stringify(verify()));
