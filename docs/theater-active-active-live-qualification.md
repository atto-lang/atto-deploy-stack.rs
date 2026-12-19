# Live active-active ingress qualification

DRAFT / NOT_EXECUTED. Extends the existing [bare-metal two-peer ingress #44](https://github.com/atto-lang/atto-deploy-stack.rs/pull/44), current v2 runtime control protocol and durable operations ledger. Does not install infrastructure or modify BGP, DNS, live traffic or credentials. Existing operator authorization and rollback remain mandatory.

## Staging topology

Use an isolated authorized staging environment with two independently scheduled ingress replicas and at least one separate actor service process. Begin with direct listener endpoints and an internal test driver; only subsequently qualify the existing MetalLB/ECMP topology with separately authorized routers. Avoid making the control plane a per-request dependency. Readiness reflects ability to admit the declared service; liveness is not actor ownership.

## Acceptance

1. Record exact deployment manifest, artifact digests, node/process incarnation and advertised ready endpoints. Run a baseline through each ingress separately and both concurrently.
2. Drain one ingress; stop new admission there, allow bounded completion, keep the other serving. Verify interrupted requests are classified as rejected, completed or outcome-unknown, not silently retried.
3. Stop an ingress without drain under synthetic load; verify new requests resume within a separately declared test deadline on remaining healthy ingress. Record actual loss and recovery time, not a fixed promise.
4. Remove a worker and reconcile readiness; no stale process generation control command may mutate replacement. Durable intent, acknowledgment and convergence remain distinct.
5. Stage the replacement with an exact expected live epoch, record operation ID and checked resource overlap, then reconcile. A stale plan or unauthorized operation must have no effect.
6. Test each separately approved router peer withdrawal and recovery only after direct listener tests pass; report actual routing convergence and failure model. Never equate multiple ingress replicas with independent network fault domains.

Collect per-ingress latency, bounded queue depth, rejection and in-flight counts, process exits and reconciler receipts. Keep workloads synthetic; no production deployment. Stop on unexpected route advertisement or loss of operator control; use the existing rollback guide. Live test remains required beyond offline schema validation. No auto-apply upon merge.
