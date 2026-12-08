// Independent bounded decimal-u64 reference model, not Rust/JSON implementation execution.
function verify(){
 const max=(1n<<64n)-1n;
 function candidate(s){if(s.length>20||!/^[0-9]+$/.test(s))return null;const v=BigInt(s);return v>0n&&v<=max&&v.toString()===s?v:null}
 function oracle(s){if(!s.length||s.length>20||s[0]==="0")return null;let v=0n;for(const c of s){let d=c.charCodeAt(0)-48;if(d<0||d>9)return null;v=v*10n+BigInt(d);if(v>max)return null}return v}
 let n=0,accepted=0;function check(s){const a=candidate(s),b=oracle(s);if(a!==b)throw Error("mismatch "+JSON.stringify(s));n++;if(a!==null)accepted++}
 const alphabet=["0","1","2","9","+","-"," ","\n","e",".","١"];
 function walk(s,depth){check(s);if(depth>0)for(const c of alphabet)walk(s+c,depth-1)}
 walk("",4);
 for(const x of [0n,1n,(1n<<53n)-1n,1n<<53n,(1n<<63n)-1n,1n<<63n,max])for(let d=-32n;d<=32n;d++){let s=(x+d).toString();check(s);check("0"+s);check("+"+s);check(s+"0");}
 const witness=9007199254740993n;if(BigInt(Number(witness))===witness)throw Error("rounding negative control failed");if(candidate("01")!==null||candidate((max+1n).toString())!==null)throw Error("boundary controls failed");
 return {cases:n,accepted,rejected:n-accepted,roundingWitness:witness.toString()};
}
console.log(JSON.stringify(verify()));
