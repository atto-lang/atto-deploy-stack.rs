# Runtime control protocol v2

The process-local runtime adapter exposes the following authenticated routes beneath `/__atto/control/v2`:

| Method | Path | Meaning |
|---|---|---|
| GET | `/snapshot` | Bounded process and actor-group summary (no full actor dump) |
| GET | `/actors?process_generation={uuid}&limit=100&sort=retained_bytes&cursor=…` | Cursor-paginated actor inspection bound to one process incarnation |
| GET | `/groups/{group}/supervisor-snapshot?process_generation={uuid}&actor_id={uuid}&actor_generation={generation}` | Optional read-only inventory for the exact target actor |
| POST | `/groups/{group}/scale` | Set supervisor-managed desired replicas |
| POST | `/deployments` | Submit a deployment request to the runtime supervisor |
| POST | `/actors/{actor_id}/restart` | Request restart of an exact actor generation |

All requests/responses carry or imply API version 2. Unknown versions must be rejected. Mutations carry a UUID idempotency key; duplicate requests must return the original operation result rather than execute twice. Scale requests must include both the observed group generation and the observed process generation as required optimistic-concurrency preconditions.

### Supervisor inventory

Capture the target image, deployment epochs, parent identity, restart policy and complete direct-child registration order under one lifecycle read. Return the `SupervisorInventory` envelope with `api_version: 2` and a `snapshot` as defined in the [upgrade contract](hot-upgrade-v1.md). Limit the snapshot to 256 children and the wire response to 64 KiB. Return `409 stale_process_generation` for a different boot, `409 stale_actor_generation` for a replaced incarnation, and `404 unknown_supervised_child` when the target is absent from the group. The control plane reports unsupported inventory when a legacy adapter has no route. Backends can mount the Rust process-local adapter with their own `SupervisorInventorySource` or implement the same wire contract directly.

## Process incarnation and stale-command rejection

Every runtime process MUST generate one cryptographically random UUID when it starts. This `process_generation` is immutable for the lifetime of that process and MUST be newly generated on every restart; it must not be restored from a persisted snapshot, derived from a PID, or reused. It is separate from the stable `process_id`.

Every process snapshot and actor page returns both `process_id` and `process_generation`. Every actor-list request supplies the expected process generation as a query parameter. Every deploy, scale, and restart command carries `expected_process_generation`. Before any command side effect, the runtime must compare the supplied generation to its current boot generation and reject mismatches with HTTP 409 and a structured `stale_process_generation` error. The runtime must not “helpfully” re-resolve the request against the new process incarnation.

The console must take the generation from the latest authenticated process snapshot and send that exact UUID with actor inspection and mutations. A page returned for another process incarnation must be discarded. Actor and group generation counters remain useful within a process, but are no longer relied upon as the sole stale-reference protection across process restarts.

## Required runtime behavior

- Authenticate every request with the configured runtime credential.
- Validate request version, resource names, replica bounds, actor generation, process generation, and page bounds.
- Generate a fresh immutable process-generation UUID at every process start and include it in all process snapshots and actor pages.
- Reject deploy, scale, restart, and actor-list requests whose expected process generation is not the current boot generation before any side effect. Return HTTP 409 with `stale_process_generation`.
- Return actor lists in bounded pages; opaque cursors must be bound to a process incarnation/snapshot and must not permit unbounded scans.
- Re-check group generation when `expected_generation` is present.
- Route restart requests through the actor's supervisor. Never destroy or recreate actor internals directly from the control plane.
- Reject unsafe scale operations (singleton/stateful-unmanaged) unless a supported migration strategy is specified.
- Acknowledge admission with an operation ID. Expose subsequent convergence through snapshots and, later, operation-status events.
- Include process ID, process generation, and actor generation in snapshots. A reused actor ID must have a larger generation.
- Return memory counters with explicit meanings: retained, cumulative allocated, cumulative freed, shared-retained, and unattributed are distinct quantities.
- State whether a snapshot is internally consistent. Approximate snapshots must set `accounting_consistent=false`.
- Do not perform heap scans on the normal snapshot path. Use allocator hooks, per-worker/sharded counters, and optional sampled profiling.

## Measurement semantics

`retained_bytes` is live memory directly attributed to an actor generation. `allocated_total_bytes` and `freed_total_bytes` are cumulative counters and are not added to retained memory. Shared references are reported separately, not charged as direct ownership. `unattributed_bytes` records runtime/process memory that cannot yet be attributed.

Process RSS is an operating-system measurement and will not generally equal the sum of actor retained bytes: allocator fragmentation, runtime metadata, code mappings, stacks, native allocations, and shared pages must remain visible as separate categories.

## Compatibility

The Rust crate `atto-control-protocol` is the source of truth for the initial Rust wire types. Backend adapters must implement equivalent schemas and cross-backend conformance tests before claiming support. Breaking changes require a new API version; additive optional fields are preferred.


## Hardened transport requirements

- The control plane rejects duplicate process IDs during startup and caps configured process endpoints at 128.
- Process summaries are queried with bounded concurrency (at most 16 runtime probes in flight).
- Actor pages include the process ID and are rejected if they identify a different process, exceed the requested page size, or return an oversized next cursor.
- The API rejects request bodies larger than 64 KiB and never caches authenticated API responses.
- Runtime HTTP redirects are disabled so bearer credentials cannot be forwarded to redirect destinations.
- Resource path segments `.` and `..` are invalid, including when the rest of the value would otherwise be a valid path segment.
- The console selects one process for actor inspection and fetches one bounded page at a time rather than fan-out querying every process on every refresh.
- The console HTML uses restrictive security headers, including a same-origin-only connection policy and frame denial.


## Version 2 migration

Protocol v2 is intentionally not wire-compatible with v1 because process-generation preconditions are required fields. The management API path is `/api/v2`; the process-local runtime path is `/__atto/control/v2`. A runtime that has not implemented v2 must fail closed and must not accept v1 lifecycle mutations from the v2 control plane. Mixed-version rollouts require an explicit adapter/compatibility deployment; the v2 console must not silently downgrade.


## Durable operation receipts and process incarnation

Every mutation carries the expected process-generation UUID from the latest process snapshot. A runtime must compare it to its current boot generation before accepting the command. A mismatch returns a definitive HTTP 409 and must not perform side effects.

The runtime must also durably bind each idempotency key to the normalized command identity and its operation receipt before applying effects. Repeating the same key with the same command returns the original operation ID and acceptance timestamp. Reusing the key for a different command is rejected without side effects. The control plane records the same process-generation UUID in the operation target and includes it in the SHA-256 request fingerprint.

The control plane distinguishes definitive, non-retryable runtime 4xx rejections from uncertain outcomes such as transport loss, retryable runtime errors, 5xx responses, and malformed success receipts. Uncertain outcomes remain pending and may only be retried with the same idempotency key. Runtime-side durable deduplication must be implemented and tested by each backend before claiming production retry safety.
