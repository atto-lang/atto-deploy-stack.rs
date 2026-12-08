// Bounded abstract transcript field-binding model; does not prove cryptographic security.
function verify(){
 const R=[0,1],D=[0,1],M=[1,2,3],B=[1,2],A=[0,1,2],V=[0,1];
 const states=[];
 for(const roster of R)for(const domain of D)for(const member of M)for(const ballot of B)for(const accepted of A)for(const value of V){if(accepted>ballot||(!accepted&&value))continue;states.push({roster,domain,member,ballot,accepted,value})}
 const encode=(r,mode)=>JSON.stringify([mode==="omit-roster"?0:r.roster,mode==="omit-domain"?0:r.domain,mode==="omit-member"?0:r.member,mode==="omit-ballot"?0:r.ballot,r.accepted,mode==="omit-value"?0:r.value]);
 const modes=["correct","omit-roster","omit-domain","omit-member","omit-ballot","omit-value"];
 const results={};
 for(const mode of modes){let collisions=0;const seen=new Map();for(const r of states){const k=encode(r,mode);if(seen.has(k))collisions++;seen.set(k,r)}results[mode]=collisions;}
 // Unique member key enrollment: no one key may count as two identities.
 let rosterChecks=0,weakAlias=0;for(let a=1;a<=3;a++)for(let b=1;b<=3;b++)for(let c=1;c<=3;c++){const keys=[a,b,c];rosterChecks++;if(new Set(keys).size!==3)weakAlias++;}
 if(results.correct!==0||modes.slice(1).some(m=>!results[m])||!weakAlias)throw Error("gate");
 return {transcripts:states.length,results,rosterChecks,weakAlias};
}
console.log(JSON.stringify(verify()));
