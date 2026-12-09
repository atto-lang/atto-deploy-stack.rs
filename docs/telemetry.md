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
- The collector has exclusive mutable ownership during flush. It is not a
  concurrent runtime queue, lock-free ring, or zero-GC implementation.
  Serialization allocates on the collector side.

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

## Rollout

1. Qualify Rust formatting, tests and clippy at the exact PR head.
2. Run a real ClickHouse integration test: schema, JSONEachRow, rejection,
   retry after lost response, duplicate-aware queries, timeout, and TTL.
3. Add a bounded producer-to-collector handoff with no allocations after
   initialization; define drop accounting, shutdown and cancellation.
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
