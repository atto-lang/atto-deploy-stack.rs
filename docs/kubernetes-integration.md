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

## Observation decoding v2

The pure JSON decoder accepts only apps/v1 Deployment objects with explicit identity, opaque resourceVersion, positive bounded generation and nonnegative signed-32-bit replica counters. Missing status counters defer reconciliation; Kubernetes may legitimately omit zero counters, so scale-from-zero via such observations is not yet supported. Paused deployments and nonzero/malformed terminatingReplicas defer. Absent terminatingReplicas is not a certificate that no pods are terminating. The decoder does not authenticate provenance, bound HTTP response size, inspect owner chains or contact Kubernetes. The executor remains disabled.

Four additional Rust tests authored (nine total), not executed. Synthetic JS reference: 54 fixtures, three allowed growth cases, three mutant variants detected (three mismatches per variant). Reproduce with node formal/kubernetes_observation_v2.js. This is fixture-level evidence, not a Rust refinement proof. Actual read-only kube-rs adapter and live API semantics remain pending.

## Ownership v3

Read-only ownership predicate requires same namespace, exact Pod -> ReplicaSet -> Deployment controller references (kind, API version, name and UID), exactly one controller reference per child, and nondeleting objects. It is not an authorization mechanism or consistent snapshot. Runtime incarnation and actual readiness remain independent observations. Two Rust tests added (11 total), not executed.

Executed synthetic abstract guard model: 1,024 combinations, one admitted, five omission mutants detected (three counterexamples each). Conditional-update abstract model: 36 two-writer scenarios, 54 stale/replacement attempts rejected, assuming atomic UID/version comparison. This does not establish that a Kubernetes API write implements that assumption. Reproduce with node formal/kubernetes_ownership_v3.js. No actual client, mutation, private-source transfer or compiler execution.

Backend parity target: Java, Rust, LLVM, .NET, Cranelift, Wasm, JS, Forge, Wasmtime must preserve process incarnation, actor generation, operation identity, capacity bounds and explicit drain receipts across supervisor adapters. Shared test contract only; no backend changes or execution in this slice.

## Growth intent v4

Owned GrowthIntent binds Deployment UID, namespace/name, opaque resourceVersion, generation, previous/target replica counts and capacity limit. Local revalidation recomputes the current plan and compares the whole intent. No Kubernetes writer or automatic retry is enabled. Local value equality does not detect policy ABA; the future executor must use a monotonic durable policy epoch and serialize policy updates with write admission. A read-then-write comparison alone cannot implement server-side atomicity.

Two additional Rust tests authored (13 total); native execution remains pending. The finite synthetic model explores two reconcilers, delayed commits, object replacement, external version changes and policy changes: 1,290 states, 3,650 transitions, 162 admitted commits and 1,770 rejected attempts. UID, resourceVersion and policy omission mutants detected in 132, 276 and 186 transitions respectively. Model assumes atomic server preconditions and serialized policy epochs, bounded versions and one policy change; it is not a refinement proof of GrowthIntent or live API behavior. Reproduce with node formal/kubernetes_intent_v4.js.

## Policy revision v5

GrowthIntent now requires a trusted NonZeroU64 policy epoch in both plan and revalidation. The checked next_policy_epoch helper rejects exhaustion rather than wrapping; zero cannot be constructed through the typed interface. A policy change followed by a return to identical values invalidates old intents if the authority supplies a fresh persisted epoch. This is local revalidation only. Epoch persistence, per-deployment identity binding, atomic allocation, crash recovery, rollback resistance and live conditional writes remain requirements, not implemented guarantees.

One additional Rust test authored (14 total), not compiled locally. Executed reduced-domain reference: 10,752 cases, 36 admissions, 90 eligible newer-epoch ABA rejections; nine full-width boundary inputs; three omission/overflow mutants detected (216, 1, 1 cases). Reproduce with node formal/kubernetes_policy_epoch_v5.js. The reference is not Rust or Atto backend execution. Require native tests and production adapter integration before promotion.

## Transactional policy persistence v6

The operation ledger schema advances to v3 with a strict Kubernetes policy table. Explicit enrollment pins cluster UUID, deployment UID, namespace and name; recovery reads existing state and missing rows fail closed. Revision requires the expected epoch and validates replica bounds, runs under BEGIN IMMEDIATE, stores an eight-byte big-endian unsigned epoch, and commits before returning. Duplicate enrollment and exhausted epochs fail. Ledger provisioning remains a trusted operator action; deletion or restoration of an older valid database can defeat monotonicity. Do not recreate a missing production ledger. Cluster identity must be independently established, and this store is not yet wired into GrowthIntent issuance or an API writer. Existing ledger initialization and trusted-directory assumptions remain; multi-machine consensus and rollback resistance are not claimed.

Two Rust tests authored (16 total across planner and policy store), not executed. Independently executed Python SQLite reference with equivalent schema and transaction algorithm: 64 two-connection races (128 contenders), two subprocess crash cuts (before/after commit), four malformed epoch encodings rejected; duplicate, stale, wrong-scope, capacity and exhaustion rejection passed. Python reference was not the Rust implementation. Abstract JS model: 207 states, 612 transitions, 108 commits, 216 rejected attempts, 324 precommit abort transitions; 144 stale-writer, 198 reset and 108 premature-ack counterexample opportunities counted, not executions of mutated Rust. Reproduce abstract model with node formal/kubernetes_policy_durability_v6.js. Native Rust, actual backend execution, and live cluster qualification pending.

## Scoped enrolled intents v7

EnrolledGrowthIntent obtains target, capacity and revision from the existing policy ledger, rather than accepting a caller-supplied revision. It binds the complete KubernetesPolicyKey, independently supplied cluster identity and object observation. Revalidation re-reads persisted policy and compares the complete scoped intent. Cluster identity must originate from the same trusted API as the observation. This is not a live write permit; the time-of-check/time-of-use gap, rollback resistance, and cross-process write coordination remain unresolved. The pure unscoped GrowthIntent is retained for reference/planner tests, not an execution authorization. Two more Rust tests authored (18 total), not compiled.

Executed independent Python/SQLite 3.46.1 reference locally: 160 identity/capacity combinations, 64 two-writer races (128 contenders), subprocess exit before and after commit, persisted ABA rejection after reopen, and isolation between two cluster identities sharing deployment names and UID. This is a fresh run of equivalent schema/transaction logic, not a Rust execution or exact published script claim. Executed bounded JS model: 324 states, 1,692 transitions, 180 admitted and 756 rejected revalidations; 144 ABA checks. Cluster and epoch omission variants differ in 76 and 144 checks, respectively; one additional synthetic inconsistent-snapshot control illustrates target comparison. Reproduce with node formal/kubernetes_enrolled_intent_v7.js. No live cluster or compiler backend execution.

## Durable local admission v8

Ledger schema v4 adds a strict, unique per-cluster/deployment reservation table. Admission reads policy and computes growth within BEGIN IMMEDIATE; the stored row binds operation UUID, policy epoch, opaque resourceVersion, generation, and previous/target replicas. Duplicate operation IDs or concurrent reservations reject. Policy revision checks for a reservation in the same write transaction and rejects while any reservation exists. An uncertain outcome can be recorded durably; no automatic redispatch or release is implemented. This intentionally sacrifices availability until authenticated remote outcome attribution and safe resolution are specified. The reservation is not permission to dispatch to Kubernetes; no network write exists. Rollback resistance, cluster authentication and production integration remain pending. One additional Rust test authored (19 total), not compiled.

Executed local Python/SQLite 3.46.1 independent reduced-schema reference: 64 competing-reservation races, 64 policy-versus-reservation races, 64 cross-cluster trials, two subprocess crash cuts (before/after commit), and persisted uncertain state after reopen; all assertions passed. This reference uses small integer epochs and does not exercise the full Rust schema or full-width codec. Executed abstract JS model: 25 states, 51 transitions, 10 admissions, 40 blocked reservation attempts; 20 duplicate-reservation, 12 policy-revision and 10 uncertain-release counterexample opportunities identified. Reproduce model with node formal/kubernetes_reservation_v8.js. Native tests, live cluster and Atto guest parity remain unexecuted.
