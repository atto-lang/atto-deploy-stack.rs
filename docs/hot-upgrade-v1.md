# Live actor code replacement — proposed upgrade contract v1

Status: typed request, offline preflight, and live read-only inventory and planning APIs. Live planning requires a runtime inventory producer. Upgrade mutations require a qualified runtime adapter.

## Distinct modes

- Hot swap: replace compatible immutable code without a state migration. V1 drains affected actor turns, CONTROL reservations and physical effects before publication. Do not rewrite suspended frames.
- Hot upgrade: stage a verified artifact and checkpoint/migration result before changing the active image. Message, CONTROL and capability ABI remain identical in v1. Mixed-version mailbox compatibility and arbitrary ABI migrations are explicitly out of scope.
- Rolling upgrade: sequence either mode across supervisor-managed replicas or partitions within an availability budget. Standby promotion uses a durable destination fence, not a process restart.
- Rollback: a new forward operation at a higher epoch and code revision, pointing to a known previous artifact. Requires a compatible state schema or verified reverse migration; never rewind epoch or restore old authority.

## Proposed integration

The future authenticated control-plane endpoint POST /api/v2/processes/{process}/groups/{group}/upgrades forwards a validated request to the matching runtime supervisor. Expose separate capability discovery before allowing mutations. Bind process ID/boot, group and generation, code revision, epoch, immutable current/target image identities and idempotency key. Persist the complete canonical command and intent before dispatch; same-key same-command retries reconcile one operation, changed content conflicts. Artifact and migration digests are identifiers, not signatures; trusted runtime verifies provenance and compatibility independently.

### Supervisor preflight

Run `atto-topology upgrade-plan INPUT.json` to get a JSON advisory from a supplied snapshot. The input contains the typed upgrade `request`, a `target_child` actor reference, and a `snapshot`. The snapshot records `process_id`, `process_generation`, `group`, `group_generation`, `code_revision`, `epoch`, the `current_child` and its `current` image identity, the parent `supervisor` reference, its `supervision_epoch`, its `restart_strategy`, and up to 256 direct `children` in registration order. Each child entry contains a `child` actor reference and a `kind` of `actor` or `supervisor`. Every reference carries an ID and incarnation generation.

The plan binds the request to the supplied process boot, group revision, deployed image and exact target incarnation. Its `restart_scope` lists direct-child roots that would be affected **if Director decides to restart after a terminal failure**. A supervisor root represents its entire subtree. The planned actor upgrade itself requests no restart. Replacing a supervisor requires a subtree handoff and is rejected by this preflight. The command performs no network requests. Before executing a plan, Director must independently authenticate live inventory and recheck both the deployment and supervision epochs.

### Live preflight

Run `atto-topology upgrade-plan-live INPUT.json` (or `atto deploy plan --live INPUT.json` from a compatible CLI) with `ATTO_CONTROL_URL` and `ATTO_CONTROL_TOKEN`. Send `api_version: 2`, `process_id`, `expected_process_generation`, `group`, `target_child` (ID and generation), `mode`, `target` (the candidate image identity), and optional `migration_sha256`. The control plane obtains the current image and epochs from the registered runtime adapter, including the restart strategy and complete ordered direct children. A successful plan reports `advisory_from_live_inventory`. A client can fetch the same evidence using authenticated `GET /api/v2/processes/{process}/groups/{group}/supervisor-snapshot` with the query defined in the [runtime protocol](runtime-protocol.md).

`POST /api/v2/upgrade-plans` computes an advisory using a bounded runtime GET. Repeated reads produce no operation IDs or ledger writes. A stale actor or boot requires fresh inspection. An unsupported runtime returns an explicit error.

The console's **Preview actor upgrade** form accepts the same JSON file as the live CLI. It shows the runtime's current image, the candidate image and the affected actor or supervisor roots without exposing upgrade mutations.

## Runtime-owned phases

prepared -> draining -> drained -> staged -> fenced -> committed. Freeze new admission, await actual physical retirement, verify checkpoint/migration and image, advance all participating durable destination fences, then publish runtime routing and active code revision with durable receipt. Preserve queued messages; never duplicate admission or silently discard pending effects. Admission is not convergence. A pre-fence abort is possible only with authenticated proof of nonpublication AND restoration of old authority. After fence or uncertain outcome, reconcile durable state; no automatic retry or rollback. If a fence cannot be established, remain closed. Retain old code until the last pin is physically retired; enforce bounded retired-image memory. V1 requires all affected frames to drain; nonblocking pinned-old-frame swaps are future separately qualified capability.

Existing Java SupervisorHotUpgradeGateV1 and SupervisorCodeSlot are relevant host primitives. Integrate with SupervisorStorageEpochAuthority, durable operation ledger, proxy delivery fences and event journal; do not expose host seals to guest code. Runtime adapters must prove the full commit receipt including process/boot/group, original request digest, new code revision and epoch, checkpoint, migration result and destination fence identities. Upgrade coordinator must persist each phase and recover ambiguous operations after crash. No network or persistence implementation is supplied by the reference.

## Verification scope

formal/upgrade_contract.mjs is a finite host transition reference. Evidence booleans represent independently authenticated, identity-bound runtime facts, not caller-supplied wire authority. Node test exhaustively varies 17 evidence flags across eight phases, eight events and both modes (16,777,216 comparisons at epoch 1), plus two positive histories, ambiguous/terminal and JS safe-integer exhaustion controls. This is not a native Rust test, distributed proof or executed Atto guest. Full signed-64 wire counters must use lossless encoding in JavaScript adapters; reference uses bounded safe integers only.
