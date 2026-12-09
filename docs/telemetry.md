# Atto telemetry v1: ClickHouse collector reference

This is an opt-in collector library, not an enabled service or an actor runtime
integration. Existing SQLite command/audit durability is unchanged.

## Contract

- A fixed-size event carries process ID, boot generation, source sequence,
  optional actor ID and actor generation, timestamp, event kind, unsigned
  measurement, and positive inverse sampling probability.
- Producers must allocate unique, non-wrapping sequences per process generation.
  The collector validates identity shape, not uniqueness or authenticity.
- Queue capacity: 1–65,536 events; batch: 1–4,096 events and no more than
  configured queue capacity. The encoded body limit is 2 MiB.
- Full buffers reject newest events and increment a saturating drop counter.
  Invalid events increment a separate counter. No eviction of admitted rows.
- The single-owner collector preserves the prepared prefix across retries.
  Only a successful HTTP insert with a fully consumed empty response removes
  that prefix. A lost response can cause duplicates. Do not claim exactly-once.
- Queue and counters are volatile; process crash loses buffered events.
  This is deliberately not the durable audit ledger.
- The async sink uses a ten-second request timeout, no redirect following,
  no environment proxy, a fixed INSERT statement, and synchronous ClickHouse
  inserts. The endpoint is trusted operator configuration, not event input.
  TLS is required except literal loopback HTTP for local development.
  Configure least-privilege credentials outside source control.
- The collector has exclusive mutable ownership during flush. Serialization
  allocates on the collector side. The separate `telemetry::handoff` reference
  provides single-owner producer and consumer handles, preallocated storage,
  a non-waiting `try_lock` admission path and a 64-event drain budget. This is
  not lock-free or a proof of allocation behavior on every runtime backend.
- Handoff capacity is 1–4,096 events per worker. Contention, saturation,
  invalid events and mutex poisoning have separate producer-side counters.
  Consumers retain the FIFO prefix when the collector is full. No lock is
  held during network I/O. Shutdown and producer-counter collection still
  require explicit integration.

## Storage and queries

Apply deploy/clickhouse/events-v1.sql using a separate schema admin.
The default 30-day TTL is a proposed policy; change to deployment requirements.
Use a dedicated INSERT role and a distinct SELECT role. Do not expose this
single-tenant reference table to untrusted tenants.

Example (deduplicates retries by source event identity before aggregation):

```sql
SELECT kind, count() AS observed_events, sum(sample_weight) AS estimated_events
FROM
(
    SELECT
        process_id, process_generation, sequence,
        any(kind) AS kind, any(sample_weight) AS sample_weight
    FROM atto_telemetry.events_v1
    WHERE event_time >= now() - INTERVAL 5 MINUTE
    GROUP BY process_id, process_generation, sequence
)
GROUP BY kind
ORDER BY estimated_events DESC;
```

Weighted counts are meaningful only with a documented inclusion probability.
Do not multiply gauge values, cumulative counters or percentiles indiscriminately
by sample weight. Sequence reuse or conflicting payloads violate the source
contract and require a separate diagnostic. For exact investigations use
unsampled data and account for collector drops.

## Verification obligations

For nonsaturated counters, accepted = acknowledged + queue length.
Always maintain 0 <= pending <= min(queue length, batch limit) and
queue length <= capacity. Failed or cancelled inserts do not acknowledge.
The Rust tests enumerate 16,384 seven-operation histories, comparing queue
transitions and retry bytes against a small reference model. They are bounded
tests, not an unbounded proof or an executed CI receipt.

## Qualification additions

`verification/telemetry_handoff_model.py` enumerates 279,936 sequential
histories (1,959,552 transitions) of two bounded queues, admission, draining,
prepare, acknowledge and failed admission. The model checks FIFO conservation,
capacity and retry-prefix preservation; it does not model actual Rust mutex
scheduling or network failure. Run with Python 3.

The Rust CI now includes an isolated ClickHouse 25.8 service, with disposable
local test credentials. It applies the reference DDL and runs the ignored
`clickhouse_telemetry` integration test for rejection, successful retry and
duplicate-aware queries. The duplicate case intentionally reinserts one event;
it does not simulate a lost response. The service image uses a version-series
tag rather than a digest. Live qualification is not established until the
corresponding job actually executes successfully.

## Rollout

1. Qualify Rust formatting, tests and clippy at the exact PR head.
2. Run a real ClickHouse integration test: schema, JSONEachRow, rejection,
   retry after lost response, duplicate-aware queries, timeout, and TTL.
3. Qualify the reference bounded producer handoff and measure allocations;
   implement runtime-specific nonblocking paths, shutdown and cancellation.
4. Specify canonical wire events in the standard library and shared parity
   fixtures for Java, Rust, LLVM, .NET, Cranelift, Wasm, JS, Forge and Wasmtime.
5. Instrument actor lifecycle, mailboxes, scheduling and memory in runtime
   backends. Ensure telemetry cannot block actor progress.
6. Add OpenTelemetry and Prometheus adapters; introduce sampled wide events,
   traces and logs with explicit size, redaction and cardinality limits.
7. Add authenticated query/dashboard support, retention controls, resource
   isolation and tenant boundaries to the deploy console.
8. Model-check buffer ownership, cancellation and bounded handoff; benchmark
   producer overhead and collector throughput under saturation.

No cross-organization CI mirror is authorized or required by this change.

## Atomic SPSC reference

On targets with 64-bit atomics, `telemetry::spsc::channel` supplies a second
handoff implementation. It uses a sentinel slot, separate cache-aligned
published cursors, and twelve atomic words per fixed-size event. The producer
checks capacity, writes relaxed payload words, then publishes the tail with
Release ordering. The consumer acquires the tail, reads the payload, and
releases the head only after collector admission. The producer acquires that
head before reuse. No mutex, unsafe code, network I/O or allocation is present
in the emission method; actual allocator instrumentation is still required.
The actor runtime should never spin on Full (the stress test retries only to
verify delivery order). One producer and one consumer are enforced by distinct
non-cloneable handles. Producer finish/drop now publishes closure; the consumer distinguishes Open,
Draining and Finished. Consumer drop publishes disconnection. An emission
racing with disconnect may still be accepted; abrupt consumer exit can lose
queued events. Finished means local handoff empty, not remote delivery.
External lifecycle coordination is still needed for collector final flush.

Run `node verification/telemetry_spsc_model.js`. The executed sequentially
consistent abstraction enumerates 371 distinct states and 592 transitions
across capacities 1, 2, 3 and six events each. Both early-tail-publication
and ignored-full negative controls are detected. This is not an exhaustive
Rust weak-memory or compiler-reordering proof. It models two payload words,
not the full UUID/measurement encoding. Rust tests cover full payload FIFO,
capacity-one wraparound, invalid admission and 100,000 concurrent events;
they need executed CI. Loom or an equivalent weak-memory qualification,
allocation counts, coordinated process shutdown, backend parity and performance remain open.

## Shutdown and retry gate

The atomic producer exposes `finish(self)`, returning final local counters
while Drop publishes producer closure with Release ordering. Consumer state
acquires closure before reading the final tail; closure cannot turn queued
events into an empty completed handoff. A dropped consumer sets a flag and
observed disconnection rejects subsequent emissions without waiting.
Concurrent disconnection is not a transactional delivery guarantee.

`telemetry::retry::RetryGate` is a collector-side, opt-in scheduling gate.
Transient HTTP failures (408, 429, 5xx) and ambiguous transport/body errors
trigger exponential delay from 250 ms to a 30-second cap. Other failures
block automatic retries until an explicit operator reset. The gate reserves
the request budget (10 seconds) plus delay before awaiting an export, so a
cancelled attempt retains both its batch and its cooldown. Successful
completion resets the gate. It neither spawns tasks nor sleeps; a caller
must schedule attempts and may drain rings between attempts. It does not
implement jitter, Retry-After, a durable spool, or an overall retry limit.

The executable lifecycle abstraction explores 262,144 six-operation
histories and 1,572,864 transitions, checking queue capacity, conservation,
control-operation nonmutation and bounded deadlines. Its abstract time and
disconnect semantics are not a weak-memory or real HTTP proof. Rust tests
cover producer completion, consumer disconnect, cooldown after cancellation,
transient recovery and explicit operator reset; exact-head execution remains
required. Overall final-flush deadline and abandoned event accounting remain
runtime integration tasks.
