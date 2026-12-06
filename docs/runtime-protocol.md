# Runtime control protocol v1

The process-local runtime adapter exposes the following authenticated routes beneath `/__atto/control/v1`:

| Method | Path | Meaning |
|---|---|---|
| GET | `/snapshot` | Bounded process and actor-group summary (no full actor dump) |
| GET | `/actors?limit=100&sort=retained_bytes&cursor=…` | Cursor-paginated actor inspection |
| POST | `/groups/{group}/scale` | Set supervisor-managed desired replicas |
| POST | `/deployments` | Submit a deployment request to the runtime supervisor |
| POST | `/actors/{actor_id}/restart` | Request restart of an exact actor generation |

All requests/responses carry or imply API version 1. Unknown versions must be rejected. Mutations carry a UUID idempotency key; duplicate requests must return the original operation result rather than execute twice. Scale requests must include the observed group generation as a required optimistic-concurrency precondition.

## Required runtime behavior

- Authenticate every request with the configured runtime credential.
- Validate request version, resource names, replica bounds, actor generation, and page bounds.
- Return actor lists in bounded pages; opaque cursors must be bound to a process incarnation/snapshot and must not permit unbounded scans.
- Re-check group generation when `expected_generation` is present.
- Route restart requests through the actor's supervisor. Never destroy or recreate actor internals directly from the control plane.
- Reject unsafe scale operations (singleton/stateful-unmanaged) unless a supported migration strategy is specified.
- Acknowledge admission with an operation ID. Expose subsequent convergence through snapshots and, later, operation-status events.
- Include the process ID and actor generation in snapshots. A reused actor ID must have a larger generation.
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
