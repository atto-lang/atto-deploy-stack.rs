# Operational observability, SLOs, and audit trail v1

Status: proposal; design only. No implementation, runtime integration, or CI qualification is claimed.

## Goals

Make the Atto control plane useful to SREs and platform teams without turning it into a second source of truth for actor state. The runtime remains authoritative for actor lifecycle, resource accounting, and supervisor decisions. The control plane aggregates observations, evaluates operator-defined objectives, records management actions, and presents evidence.

This proposal is additive to the v1 process snapshot and paginated actor APIs. It does not require a new runtime API version for existing fields.

## 1. Observability contract

### Signal ownership

- Runtime adapters produce process and actor measurements from bounded counters, allocator hooks, and scheduler instrumentation.
- The control plane samples and aggregates those measurements; it must not scan heaps or enumerate an unbounded actor set on a request path.
- The UI and CLI consume the same read API. Neither is allowed a privileged shortcut to runtime internals.
- A missing or unsupported measurement is represented as unavailable, never silently coerced to zero.

### Required dimensions

Process scope: process ID, runtime version, host/node identity when configured, sample timestamp, uptime, CPU, RSS, heap, native memory, stack memory, mailbox memory, actor counts, and accounting consistency.

Actor scope: actor ID plus generation, group, actor type, lifecycle, retained bytes, shared-retained bytes, mailbox bytes/messages, oldest message age, cumulative allocation/free counters, CPU time, restart count, and last state transition.

Group scope: group name and generation, state model, desired/ready/starting/failed replicas, mailbox pressure, and supervisor state.

All counters must specify unit, monotonicity, reset boundary, ownership semantics, and whether sampling is exact or approximate. Process RSS must not be presented as the sum of actor retained bytes. Shared and unattributed memory remain separate.

### Cardinality and overhead limits

- Never use actor ID, request ID, trace ID, or arbitrary user input as a Prometheus-style metric label.
- High-cardinality identity belongs in paginated detail APIs and traces, not metric dimensions.
- Aggregate metrics use bounded labels: process, group, actor type, lifecycle, and outcome, subject to configured cardinality caps.
- Sampling interval and actor-detail retention are configurable and bounded.
- A telemetry failure must not block actor scheduling or mailbox processing.
- Instrumentation overhead must be benchmarked against a no-instrumentation baseline; publish p50/p95/p99 latency and allocation deltas before enabling detailed sampling by default.

## 2. SLO and error-budget model

SLOs are policy objects owned by the control plane, scoped to a service or actor group, and evaluated from runtime/ingress observations. They do not imply that the runtime can infer end-user availability without an ingress or request-outcome source.

Initial objective types:

1. Availability: good eligible requests / total eligible requests.
2. Latency: eligible requests within a configured threshold / total eligible requests.
3. Processing freshness: messages completed before a configured age / eligible messages.
4. Capacity health: time a group has sufficient ready replicas / eligible wall-clock time.

Every SLO must define:
- Stable objective ID and revision.
- Scope and measurement source.
- Good-event and eligible-event definitions.
- Exclusions, including maintenance windows, explicitly and audibly.
- Rolling windows and objective target.
- Missing-data policy (unknown is not good).
- Burn-rate alert policy and notification route.
- Owner and change history.

Error budget is derived from the objective and measured window. It is not an independent counter that can drift from the SLO definition. Report both remaining budget and the evidence coverage used to calculate it.

Use multi-window, multi-burn-rate alerts to avoid paging on isolated short spikes. Initial defaults should be conservative and configurable; no universal threshold is hard-coded as a product guarantee.

## 3. Operational event and audit model

Management actions produce append-only audit events with:
- event ID and schema version;
- UTC occurrence time and control-plane receipt time;
- authenticated principal and authentication method;
- action, target resource, and target generation;
- idempotency key and operation ID where applicable;
- requested change (redacted and size-bounded);
- decision: accepted, rejected, or failed;
- reason code and policy revision;
- runtime acknowledgement and subsequent observed convergence, when available;
- correlation/trace ID.

Do not record bearer tokens, secret values, request authorization headers, or unredacted configuration payloads. Secrets are represented by stable secret references and version identifiers only.

Audit recording rules:
- A mutation must not be reported as accepted unless its audit intent has been durably recorded or the API explicitly reports that durable audit is unavailable and fails closed.
- Runtime acknowledgement and observed convergence are separate events.
- Retries with the same idempotency key map to the original operation and must not produce a second logical mutation.
- Audit storage is append-only to the application; retention, export, and deletion follow an explicit administrator policy.
- The control plane must expose audit health and storage capacity. It must not silently drop audit events on disk-full or write failure.

## 4. Read APIs and UI

Proposed additive endpoints (names are provisional until implementation review):

| Method | Path | Purpose |
|---|---|---|
| GET | /api/v1/observability/summary | Bounded fleet/process/group aggregate |
| GET | /api/v1/observability/groups/{group} | Group health and resource summary |
| GET | /api/v1/slo | List SLO definitions and current evaluations |
| POST | /api/v1/slo | Create or revise an SLO (admin policy) |
| GET | /api/v1/slo/{id}/history | Bounded time-series and evidence coverage |
| GET | /api/v1/audit/events | Filtered, cursor-paginated audit history |
| GET | /api/v1/operations/{id} | Accepted/rejected/running/converged/failed operation status |

All list APIs require bounded page sizes, opaque cursors, stable sorting, and process/tenant scoping. Time ranges must have maximum spans. Queries must reject malformed filters rather than silently widening scope.

UI views:
- Fleet: process health, cluster health, actor/group totals, resource pressure.
- Service/group: desired versus ready replicas, mailbox pressure, memory and CPU, recent restarts.
- SLO: objective, burn rate, error budget, data coverage, active alerts.
- Operations: requested action, acknowledgement, convergence, failure reason.
- Audit: principal, action, target, decision, and correlation trail.

## 5. Security and tenancy

- Preserve the existing loopback-by-default and distinct operator/runtime credentials.
- Add per-principal RBAC before supporting multiple operators or tenants. A single shared bearer token is local-MVP authentication, not enterprise identity.
- Authorize every read and mutation by tenant/process scope; deny by default.
- Audit access to sensitive configuration and actor detail, not only mutations.
- Redact secrets before persistence, logging, tracing, and UI rendering.
- Bound query cost, response bytes, concurrent detail requests, and retention.
- Remote operation requires TLS, credential rotation, and explicit trust configuration.

## 6. Failure behavior

- Runtime unavailable: display stale/unavailable with last sample time; never render zero health.
- Inconsistent accounting snapshot: display the inconsistency marker and do not calculate precise attribution totals from it.
- SLO source missing: evaluation becomes unknown; it cannot improve the error budget.
- Audit store unavailable: reject privileged mutations by default.
- Event stream disconnect: clients resume from a durable cursor; polling remains the fallback.
- Clock skew: retain source and receipt timestamps and flag samples outside configured skew bounds.

## 7. Acceptance tests

Protocol and API:
- Reject unbounded time ranges, oversized pages, malformed cursors, unsupported versions, and cross-tenant resource IDs.
- Verify metric aggregation never labels by actor ID or trace ID.
- Verify missing telemetry is unknown, not zero or good.
- Verify approximate memory accounting is visibly marked and never represented as exact.
- Verify SLO revisions create immutable evaluation history and cannot rewrite past measurements.
- Verify burn-rate calculations against fixed, independently computed fixtures.
- Verify audit redaction for tokens, secret values, and sensitive payloads.
- Inject audit-store full, timeout, and write failures; confirm privileged mutations fail closed.
- Verify idempotent retries create one logical operation and one mutation.
- Verify acknowledgement and convergence are distinct lifecycle states.
- Test pagination under concurrent actor creation/deletion without duplicate or unbounded scans.
- Benchmark no-op, aggregate-only, and detailed-sampling modes; publish overhead and cardinality results.

## 8. Delivery slices

1. Read-only fleet/group summary using existing snapshot data; no new runtime behavior.
2. Durable operation records and audit intent/outcome with fail-closed mutation handling.
3. SLO definition/evaluation engine with deterministic fixtures and data-coverage semantics.
4. UI fleet, group, operation, and audit views.
5. Runtime instrumentation parity and conformance across Java, Rust, LLVM, Forge, Wasm, .NET, and Cranelift backends.
6. Alert delivery and event streaming after authorization, retention, and replay semantics are qualified.

## Non-goals

- Replacing Prometheus, OpenTelemetry, Kubernetes, or existing enterprise identity providers.
- Claiming end-to-end availability without an authoritative request-outcome source.
- Claiming exact per-actor memory where the backend can only provide approximate attribution.
- Performing automatic remediation before permissions, rate limits, idempotency, cancellation, and rollback semantics are qualified.

## Evidence status

This document defines proposed contracts and acceptance criteria only. Runtime implementation, cross-backend conformance, formal verification, performance measurement, and CI execution are **NOT_EXECUTED** for this proposal.


## Implementation checkpoint

The draft branch now contains an initial executable slice for delivery slice 2:
- SQLite operation intent records and operation status transitions.
- Transactional intent + audit event writes and transactional state transition + audit event writes.
- Fail-closed mutation ordering for scale, deploy, and actor-restart control-plane handlers.
- Authenticated operation lookup and bounded audit event reads.

This does not complete the entire operational ledger feature. In particular, reconciliation/convergence events from runtime snapshots are not yet connected; the local shared bearer token is not per-user identity; retention/export and tamper-evident external anchoring are not implemented.

**Evidence classification:** implementation committed, but compilation, tests, Clippy, CI on the latest exact head, runtime integration, performance measurement, and formal verification are **NOT_EXECUTED**. An earlier CI run was cancelled before any steps executed and is not evidence of a pass.


## Retry and runtime receipt hardening checkpoint

The ledger now stores the runtime operation ID, runtime acceptance timestamp, and a bounded generic receipt message separately from the control-plane operation ID. This lets clients correlate control-plane audit history with runtime operation history.

A transport error or timeout is recorded as an **unknown dispatch outcome**, not a false failure. The operation remains pending with its original idempotency key. Retrying the same command resends the same key to the runtime, whose protocol contract requires returning the original result for duplicate keys. Once the runtime receipt is obtained, it is transactionally persisted; subsequent API retries return the stored receipt without dispatching again.

The schema advances additively from v1 to v2, adding nullable runtime receipt columns while preserving existing operation rows. Tests cover v1 migration and retry recovery after an ambiguous dispatch.

This is still not a distributed transaction between the control-plane SQLite database and the runtime. A runtime that does not correctly implement idempotency can still duplicate effects; cross-process runtime-side deduplication must be qualified before production use.

**Evidence status remains:** implementation committed; compile, test, Clippy and exact-head CI results are pending. No execution claim is made until actual steps complete.


## Console implementation checkpoint

The initial console now renders the actor pages returned by the bounded runtime API rather than trying to read actors out of a process summary. It also renders group-level scale controls, operation records, and audit history. The control-plane operation ID is shown alongside the runtime operation ID where the runtime has acknowledged the command. The UI still uses the local shared bearer token; it is not a per-user identity or RBAC implementation.

## Hosted qualification attempts

The exact source blobs for the workspace, both crates, the runtime client, HTTP API, configuration, ledger, UI source, and static console asset were mirrored into local-only test branches in three separate CI workspaces: `file-tunnel-test/atto-ci`, `scintilla-run-test/atto-ci`, and `zed-pkg-test/atto-ci`. All 13 source/configuration blob SHAs were read back from all three branches and matched the source branch exactly. The carriers contain no source-repository checkout, cross-organization token, secrets, or private remote access from Actions.

The `file-tunnel-test` and `scintilla-run-test` qualification workflows returned completed-failure jobs with empty step arrays; one carrier's job logs were unavailable. The `zed-pkg-test` carrier PR #37 has no associated workflow run. All three are **NOT_EXECUTED** under the CI evidence policy. No compile, test, Clippy, or formatting pass is claimed. The carrier PR is a temporary **DO NOT MERGE** qualification branch, not a product contribution.


## Runtime rejection versus uncertain outcome hardening

The runtime HTTP client now distinguishes:
- **Definitive rejection:** an HTTP 4xx response. The control-plane operation transitions to terminal `failed`, and a repeat of the same idempotency key returns conflict rather than silently dispatching again.
- **Outcome unknown:** transport failure/timeout, HTTP 5xx, or a success response whose operation receipt cannot be decoded. The operation remains pending and the same idempotency key is used for retry.

The runtime protocol now explicitly requires a durable receipt to be persisted before side effects, duplicate keys with identical commands to return the original receipt, and key reuse for a different command to be rejected without effects. This is a runtime-side conformance requirement; it is not yet proven across all Atto backends.

The ledger additionally rejects nil runtime operation IDs, zero acceptance timestamps, and timestamps outside SQLite's signed integer range. A regression test verifies that invalid receipts do not advance the operation.

**Verification:** new classification and receipt validation tests have been committed. They remain **NOT_EXECUTED** until non-empty exact-head CI steps run. Runtime-side idempotency conformance across backend adapters remains **NOT_ESTABLISHED**.


## Retry-concurrency hardening

Late responses from simultaneous retries are handled monotonically:
- A late timeout after acceptance is a no-op and cannot replace the accepted runtime receipt.
- A late timeout after definitive rejection is a no-op and cannot replace its failure code.
- Repeated definitive rejection of an already-failed operation is idempotent.
- A contradictory definitive rejection after an operation was accepted/running/converged is surfaced as a ledger conflict; it never rewrites the accepted history.

The regression suite now covers both accepted-vs-late-timeout and rejected-vs-late-timeout ordering, in addition to concurrent admission across independent SQLite connections.

## Related hardening PR

Repository PR #4, `Harden runtime transport, actor inspection, and Atto Console`, is a complementary branch based on `main`. It covers redirect refusal, duplicate process registration and fleet caps, bounded concurrent probes, actor-page validation, request body limits, response cache/security headers, and selected-process actor browsing. It edits several of the same API/runtime/UI files as this ledger branch, so it must be semantically stacked/reconciled against this branch before either change is merged; do not merge the two independent branches as if they were conflict-free.

**Qualification remains blocked:** the latest ledger changes are committed, but no exact-head non-empty CI steps have been observed. Compilation, tests, Clippy, and formatting are still **NOT_EXECUTED**.


## Additional runtime transport and registry hardening

The ledger branch also disables automatic HTTP redirects on the runtime client so an operator-configured endpoint cannot redirect the runtime bearer credential to another host. Runtime process registration now rejects duplicate process UUIDs rather than silently replacing an existing endpoint, and configuration admission is capped at 128 registered processes. A regression test covers duplicate registration.

These controls overlap with the complementary PR #4. Keep them consistent during the eventual semantic stack; do not merge the branches independently without reconciling their API/runtime/UI changes.


## HTTP and console response hardening checkpoint

- Runtime HTTP redirects are disabled so a configured runtime endpoint cannot redirect its bearer credential to another authority.
- Control-plane JSON request bodies are capped at 64 KiB.
- Authenticated API responses use `Cache-Control: no-store` and `X-Content-Type-Options: nosniff`.
- The operator console sends a restrictive Content Security Policy: no external scripts, styles, images, frames, objects, or network destinations; same-origin API connections only. Inline script/style remain enabled because the MVP embeds its static UI bundle.

A regression test verifies the API no-store and nosniff headers. This hardening overlaps with PR #4 and must be retained when the two branches are semantically reconciled.


## Console script isolation

The inline console script was extracted to `assets/app.js` and is served by the same-origin `/assets/app.js` route. The HTML now has no inline script tags. The CSP was tightened from `script-src 'unsafe-inline'` to `script-src 'self'`; inline styles remain allowed because the MVP still uses static inline style declarations. Regression tests assert the script policy and JavaScript asset headers.
