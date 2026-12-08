function model(){
 const start={owner:0,source:true,dest:false,prepared:false,up:true};
 const key=s=>JSON.stringify(s);
 function edges(s,mutant){let a=[];const add=(name,p)=>a.push([name,{...s,...p}]);if(s.up&&s.owner===0){add("prepare",{prepared:true});if(s.prepared)add("durable fence",{owner:1,source:false});}if(s.up&&s.prepared&&(s.owner===1||mutant))add("activate destination",{dest:true});if(s.up&&s.owner===1&&s.dest)add("finish",{owner:2});if(s.up)add("crash",{up:false,source:false,dest:false});else add("recover",{up:true,source:s.owner===0,dest:s.owner===2});if(s.up&&s.owner===0&&s.prepared)add("abort",{prepared:false});return a;}
 function check(mutant){const q=[[start,[]]],seen=new Set([key(start)]);let transitions=0;for(let i=0;i<q.length;i++){const [s,p]=q[i];if(s.source&&s.dest||s.source&&s.owner!==0||s.dest&&s.owner===0)return {states:seen.size,transitions,counterexample:p};for(const [event,next] of edges(s,mutant)){transitions++;const k=key(next);if(!seen.has(k)){seen.add(k);q.push([next,[...p,event]]);}}}return {states:seen.size,transitions,counterexample:null};}
 const correct=check(false),defective=check(true);if(correct.counterexample||!defective.counterexample)throw Error("model control failed");return {correct,defective};
}
console.log(JSON.stringify(model()));
