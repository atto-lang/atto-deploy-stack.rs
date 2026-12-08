import assert from 'node:assert/strict';
import {advance} from './upgrade_contract.mjs';
const base = {bound:true,authenticated:true,notPublished:true,oldAuthorityRestored:true,admissionClosed:true,control:0,effects:0,frames:0,artifactVerified:true,abiCompatible:true,sameSchema:true,checkpointVerified:true,migrationVerified:true,fenceEpoch:2,durablePublication:true,targetActive:true,preconditionsVerified:true};
const events=['drain','drained','stage','fence','publish','abort','uncertain','reconcile'];
const phases=['prepared','draining','drained','staged','fenced','committed','aborted','reconciling'];
// Independent truth-table oracle; each event has a fixed prerequisite set.
const rule={drain:['prepared','draining',[]],drained:['draining','drained',['admissionClosed','zeroControl','zeroEffects','zeroFrames']],stage:['drained','staged',['artifactVerified','abiCompatible']],fence:['staged','fenced',['nextEpoch']],publish:['fenced','committed',['nextEpoch','durablePublication','targetActive']],reconcile:['reconciling','committed',['nextEpoch','durablePublication','targetActive','preconditionsVerified']]};
function oracle(s,e,v){if(!v.bound||!v.authenticated||['committed','aborted'].includes(s.phase))return s.phase;if(e==='uncertain')return 'reconciling';if(e==='abort')return ['prepared','draining','drained','staged'].includes(s.phase)&&v.notPublished&&v.oldAuthorityRestored?'aborted':s.phase;const r=rule[e];if(s.phase!==r[0])return s.phase;const flags={...v,zeroControl:v.control===0,zeroEffects:v.effects===0,zeroFrames:v.frames===0,nextEpoch:v.fenceEpoch===2};const needed=[...r[2]];if(e==='stage')needed.push(...(s.mode==='hot_swap'?['sameSchema']:['checkpointVerified','migrationVerified']));return needed.every(x=>flags[x]===true)?r[1]:s.phase;}
const keys=Object.keys(base);let comparisons=0,changed=0;
for(const mode of ['hot_swap','hot_upgrade'])for(const phase of phases)for(const event of events)for(let mask=0;mask<1<<keys.length;mask++){
 const evidence={...base};for(let i=0;i<keys.length;i++)if(mask&(1<<i))evidence[keys[i]]=typeof base[keys[i]]==='boolean'?false:base[keys[i]]+1;
 const s={mode,phase,epoch:1,...(phase==='fenced'?{fenceEpoch:2}:{})};const got=advance(s,event,evidence);const want=oracle(s,event,evidence);assert.equal(got.phase,want);if(got.phase==='committed'&&s.phase!=='committed')assert.equal(got.epoch,2);else assert.equal(got.epoch,1);if(got.phase!==s.phase)changed++;comparisons++;
}
for(const mode of ['hot_swap','hot_upgrade']){let s={mode,phase:'prepared',epoch:1};for(const e of ['drain','drained','stage','fence','publish'])s=advance(s,e,base);assert.equal(s.phase,'committed');assert.equal(s.epoch,2);assert.equal(advance(s,'abort',base),s);}
let s={mode:'hot_upgrade',phase:'fenced',epoch:1,fenceEpoch:2};assert.equal(advance(s,'abort',base),s);s=advance(s,'uncertain',base);assert.equal(advance(s,'abort',base),s);assert.equal(advance(s,'reconcile',{...base,preconditionsVerified:false}),s);assert.equal(advance(s,'reconcile',base).phase,'committed');
assert.equal(advance({mode:'hot_swap',phase:'staged',epoch:Number.MAX_SAFE_INTEGER},'fence',{...base,fenceEpoch:Number.MAX_SAFE_INTEGER+1}).phase,'staged');
console.log(JSON.stringify({comparisons,changed,rejectedOrInert:comparisons-changed,oracleMismatches:0,positiveSequences:2,ambiguityAndExhaustion:'PASS'}));
