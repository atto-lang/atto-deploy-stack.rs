// Host reference only. The caller authenticates runtime evidence independently.
// No network, durable storage, loader, or authority to operate a live runtime.
export function advance(state, event, evidence) {
  const reject = () => state;
  if (state.phase === 'committed' || state.phase === 'aborted') return reject();
  if (!evidence || evidence.bound !== true || evidence.authenticated !== true) return reject();
  if (event === 'uncertain' && state.phase !== 'reconciling')
    return {...state, phase:'reconciling'};
  if (event === 'abort' && ['prepared','draining','drained','staged'].includes(state.phase)
      && evidence.notPublished === true && evidence.oldAuthorityRestored === true)
    return {...state, phase:'aborted'};
  if (event === 'drain' && state.phase === 'prepared') return {...state,phase:'draining'};
  if (event === 'drained' && state.phase === 'draining' && evidence.admissionClosed === true
      && evidence.control === 0 && evidence.effects === 0 && evidence.frames === 0)
    return {...state,phase:'drained'};
  if (event === 'stage' && state.phase === 'drained' && evidence.artifactVerified === true
      && evidence.abiCompatible === true && (state.mode === 'hot_swap'
        ? evidence.sameSchema === true : evidence.checkpointVerified === true && evidence.migrationVerified === true))
    return {...state,phase:'staged'};
  if (event === 'fence' && state.phase === 'staged' && evidence.fenceEpoch === state.epoch + 1
      && Number.isSafeInteger(evidence.fenceEpoch))
    return {...state,phase:'fenced',fenceEpoch:evidence.fenceEpoch};
  if (event === 'publish' && state.phase === 'fenced' && evidence.fenceEpoch === state.fenceEpoch
      && evidence.durablePublication === true && evidence.targetActive === true)
    return {...state,phase:'committed',epoch:state.fenceEpoch};
  // Ambiguous outcomes cannot use normal abort or retry. Reconciliation must
  // report an exact durable publication and the same next epoch.
  if (event === 'reconcile' && state.phase === 'reconciling' && evidence.fenceEpoch === state.epoch + 1
      && Number.isSafeInteger(evidence.fenceEpoch) && evidence.durablePublication === true
      && evidence.targetActive === true && evidence.preconditionsVerified === true)
    return {...state,phase:'committed',epoch:evidence.fenceEpoch};
  return reject();
}
