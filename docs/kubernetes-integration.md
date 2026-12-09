# Kubernetes process orchestration v1

Status: draft, pure planner only. No cluster access, RBAC, controller, mutation or runtime deployment enabled.

## Ownership and reconciliation

Kubernetes owns process placement, resource limits, pod lifecycle and network attachment. Atto owns actor placement within runtimes, mailboxes, supervisor capacity, actor state, and generation-fenced commands. A pod is not an actor. Do not map one actor to one pod.

The planner accepts a pinned Deployment UID, namespace/name, desired process replicas and an explicit maximum. Observe the actual object with an opaque resourceVersion, generation, observedGeneration and replica counts. Unknown/missing observations must not be silently defaulted to healthy values. Only growth against a stable nonterminating object is planned. NoChange does not certify actor readiness. DrainRequired never produces a write. Existing actors and their runtime desired replica counts are not modified.

A future adapter must enforce UID and resourceVersion atomically on the write, re-read on conflict and replan rather than blindly retry; do not compare resourceVersion numerically. Use one owner for Deployment replica intent: do not install an HPA or competing writer until ownership is defined. Deployment status is a lagging observation, not a safety certificate. Production adapter must account for terminating pods and overlapping rollouts.

## Rollout

1. Qualify pure Rust planner and reference model on exact head.
2. Add read-only discovery scoped to namespace, Deployment UID and pod owner references. Validate runtime process-generation independently of pod UID.
3. Implement a least-privilege client with conditional writes, bounded deadlines, durable operation receipts and conflict recovery. Never store raw cluster credentials in the ledger.
4. Add disposable-cluster tests covering replacement under same name, stale versions, concurrent reconcilers, partial rollout, restart and loss of connectivity.
5. Implement runtime readiness, drain and partition migration. Kubernetes scale-down can remove any eligible pod: do not enable it from a single pod's drain receipt. Specify safe arbitrary-victim termination or an explicitly controlled removal protocol first.
6. Integrate separate actor and process autoscaling loops with hysteresis, capacity bounds and quota. Keep stateful actor migration explicit.
7. Add optional CNI network policy and topology-aware placement. BGP/SONiC remain external infrastructure; no routing control is needed for this slice.
8. Qualify runtime adapter contracts across Java, Rust, LLVM, .NET, Cranelift, Wasm, JS, Forge and Wasmtime.

## Evidence

Five Rust tests authored, not compiled or executed locally. Reduced-domain JS reference function executed: 600,000 cases, 20 growth decisions, 40 blocked stable shrink decisions. The model shares the planner's decision rules; it is not a proof of Kubernetes behavior or Rust implementation equivalence. Reproduce with node formal/kubernetes_reconcile_v1.js. No live cluster qualification or cross-organization source transfer.
