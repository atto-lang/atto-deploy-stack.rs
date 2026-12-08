// Bounded independent timestamp policy model; not Rust refinement proof.
function verifyFreshness() {
  const max=(1n<<64n)-1n;
  const samples=[0n,1n,2n,4999n,5000n,5001n,5002n,9999n,10000n,max-5001n,max-5000n,max-1n,max];
  let cases=0,allowed=0;const mutants=new Set();
  for(const now of samples)for(const sample of samples)for(const reservation of samples)for(const commit of samples)for(const evidence of [false,true]){
    const fresh=sample>0n&&sample<=now&&now-sample<=5000n;
    const actual=fresh&&sample>reservation&&sample>=commit&&evidence;
    const expected=sample!==0n&&now>=sample&&sample>= (now>5000n?now-5000n:0n)&&reservation<sample&&commit<=sample&&evidence;
    if(actual!==expected)throw Error("freshness mismatch");
    cases++;if(actual)allowed++;
    const variants={future:sample>0n&&now-sample<=5000n&&sample>reservation&&sample>=commit&&evidence,age:sample>0n&&sample<=now&&sample>reservation&&sample>=commit&&evidence,reservation:fresh&&sample>=commit&&evidence,commit:fresh&&sample>reservation&&evidence,evidence:fresh&&sample>reservation&&sample>=commit};
    for(const [k,v] of Object.entries(variants))if(v!==expected)mutants.add(k);
  }
  if(mutants.size!==5)throw Error("negative controls missing");
  return {cases,allowed,denied:cases-allowed,mutants:mutants.size};
}
console.log(JSON.stringify(verifyFreshness()));
