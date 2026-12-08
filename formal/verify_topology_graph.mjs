function verify(){
 const n=4, edges=[];for(let i=0;i<n;i++)for(let j=0;j<n;j++)if(i!==j)edges.push([i,j]);
 const permutations=[];function perm(p){if(p.length===n){permutations.push(p);return;}for(let i=0;i<n;i++)if(!p.includes(i))perm([...p,i]);}perm([]);
 const legal=(p,es)=>es.every(([g,d])=>p.indexOf(d)<p.indexOf(g));
 function plan(es,mutant=false){let rem=new Set([0,1,2,3]),p=[];while(rem.size){let ready=[...rem].find(i=>mutant||!es.some(([g,d])=>g===i&&rem.has(d)));if(ready===undefined)return null;rem.delete(ready);p.push(ready);}return p;}
 let graphs=0,acyclic=0,cyclic=0,mutantRejected=0,oracleComparisons=0;
 for(let mask=0;mask<(1<<edges.length);mask++){
 const es=edges.filter((_,i)=>(mask>>i)&1);let oracle=false;for(const p of permutations){oracleComparisons++;if(legal(p,es))oracle=true;}
 const out=plan(es);if(Boolean(out)!==oracle||out&&!legal(out,es))throw Error("planner disagreement "+mask);
 if(oracle)acyclic++;else cyclic++;if(!legal(plan(es,true),es))mutantRejected++;graphs++;
 }
 if(!mutantRejected)throw Error("negative control survived");
 return {graphs,acyclic,cyclic,oracleComparisons,mutantRejected};
}
console.log(JSON.stringify(verify()));
