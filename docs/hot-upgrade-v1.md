# Live actor code replacement — proposed upgrade contract v1

Status: typed request and executable host reference; no live endpoint or CLI mutation is enabled.

## Distinct modes

- Hot swap: replace compatible immutable code without a state migration. V1 drains affected actor turns, CONTROL reservations and physical effects before publication. Do not rewrite suspended frames.
- Hot upgrade: stage a verified artifact and checkpoint/migration result before changing the active image. Message, CONTROL and capability ABI remain identical in v1. Mixed-version mailbox compatibility and arbitrary ABI migrations are explicitly out of scope.
- Rolling upgrade: sequence either mode across supervisor-managed replicas or partitions within an availability budget. Standby promotion uses a durable destination fence, not a process restart.
- Rollback: a new forward operation at a higher epoch and code revision, pointing to a known previous artifact. Requires a compatible state schema or verified reverse migration; never rewind epoch or restore old authority.

## Proposed integration

The future authenticated control-plane endpoint POST /api/v2/processes/{process}/groups/{group}/upgrades forwards a validated request to the matching runtime supervisor. Proposed CLI: atto-topology upgrade-plan, upgrade, upgrade-status, upgrade-abort; none are implemented by this PR. Expose separate capability discovery before allowing mutations. Bind process ID/boot, group and generation, code revision, epoch, immutable current/target image identities and idempotency key. Persist the complete canonical command and intent before dispatch; same-key same-command retries reconcile one operation, changed content conflicts. Artifact and migration digests are identifiers, not signatures; trusted runtime verifies provenance and compatibility independently.

## Runtime-owned phases

prepared -> draining -> drained -> staged -> fenced -> committed. Freeze new admission, await actual physical retirement, verify checkpoint/migration and image, advance all participating durable destination fences, then publish runtime routing and active code revision with durable receipt. Preserve queued messages; never duplicate admission or silently discard pending effects. Admission is not convergence. A pre-fence abort is possible only with authenticated proof of nonpublication AND restoration of old authority. After fence or uncertain outcome, reconcile durable state; no automatic retry or rollback. If a fence cannot be established, remain closed. Retain old code until the last pin is physically retired; enforce bounded retired-image memory. V1 requires all affected frames to drain; nonblocking pinned-old-frame swaps are future separately qualified capability.

Existing Java SupervisorHotUpgradeGateV1 and SupervisorCodeSlot are relevant host primitives. Integrate with SupervisorStorageEpochAuthority, durable operation ledger, proxy delivery fences and event journal; do not expose host seals to guest code. Runtime adapters must prove the full commit receipt including process/boot/group, original request digest, new code revision and epoch, checkpoint, migration result and destination fence identities. Upgrade coordinator must persist each phase and recover ambiguous operations after crash. No network or persistence implementation is supplied by the reference.

## Verification scope

formal/upgrade_contract.mjs is a finite host transition reference. Evidence booleans represent independently authenticated, identity-bound runtime facts, not caller-supplied wire authority. Node test exhaustively varies 17 evidence flags across eight phases, eight events and both modes (16,777,216 comparisons at epoch 1), plus two positive histories, ambiguous/terminal and JS safe-integer exhaustion controls. This is not a native Rust test, distributed proof or executed Atto guest. Full signed-64 wire counters must use lossless encoding in JavaScript adapters; reference uses bounded safe integers only.
