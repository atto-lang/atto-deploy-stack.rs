# Atto Deploy Stack

Rust control-plane and operator console for deploying Atto applications, inspecting live processes and actors, and changing supervisor-managed actor-group capacity.

## Design boundary

The deploy stack does **not** own actor state and does not clone running actors. It sends authenticated, versioned lifecycle commands to the Atto runtime in each process. A runtime supervisor decides whether and how a group can change capacity; stateful partition movement requires an explicit migration protocol.

The same control API is intended for the console, CLI, and SDKs. The web console is a client of that API, never a privileged path into runtime internals.

## Initial architecture

- `atto-control-protocol`: versioned request/response types and resource snapshots shared with runtime adapters.
- `atto-control-plane`: authenticated HTTP API, configured process registry, runtime transport, and browser console.
- Atto runtime backends: implement the process-local control endpoint and accurate actor/process accounting. Backend-specific allocators remain in their compiler/runtime repositories.

## Safety defaults

- Bind to loopback by default.
- Require an operator bearer token; never generate or ship a default credential.
- Remote binding must be explicitly enabled.
- Bound request bodies and timeouts; do not expose arbitrary runtime commands.
- Include process identity and actor generation in inspection and mutation requests.
- Scaling uses desired replicas for a supervisor-managed group and requires the runtime to validate group semantics.
- A successful control-plane response means the runtime acknowledged the command, not that the requested state has already converged.
- Mutations first record an intent in the local SQLite operation ledger; if that durable write fails, the control plane refuses to dispatch the mutation.

## Status

This repository is being bootstrapped. The first milestone is the typed process-management contract and a usable local operator console. Distributed placement, rollout orchestration, durable desired state, and autoscaling follow only after runtime capabilities are specified and tested.

## Local operation ledger

The control plane opens a SQLite database at `ATTO_CONTROL_LEDGER_PATH` (default: `./var/atto-control.sqlite3`). The parent directory is created at startup. The ledger uses WAL mode and `synchronous=FULL`; use SQLite-aware backup tooling for live databases.

Scale, deploy, and actor-restart requests are recorded before runtime dispatch. Idempotency keys are unique, and reuse for a different command is rejected. The append-only audit log is readable through the authenticated `GET /api/v1/audit/events` endpoint; operation records are readable through `GET /api/v1/operations/{operation_id}`. Audit reads currently use the same shared operator bearer token as the rest of the local MVP. The recorded principal is therefore `shared-token:local-operator`, not an individual identity. Per-user RBAC and identity-provider integration remain future work.

A durable intent means the control plane recorded the requested action; it does not mean the runtime accepted it or that the system converged. Runtime acknowledgement is stored as a separate operation transition.

## Operations roadmap

- [Architecture](docs/architecture.md)
- [Runtime control protocol v1](docs/runtime-protocol.md)
- [Operational observability, SLOs, and audit trail v1 proposal](docs/proposals/operational-observability-slo-audit-v1.md)
- [Failure-domain placement and live actor upgrades proposal](docs/proposals/nonstop-fault-tolerance-v1.md)


## Operator console: actors, operations, and audit

The local console renders process snapshots, actor-group capacity, cursor-paginated actor detail, recent control-plane operations, and append-only audit events. Actor data is fetched from the bounded actor-page endpoint; it is not inferred from process snapshots. Operation rows correlate the control-plane operation ID with the runtime operation ID and show the recorded lifecycle status. Audit rows show the principal label, action, target, decision, and safe summary.

The local MVP still uses a shared operator bearer token. A console session is not an individual user identity, and the interface must not be used as a substitute for RBAC or tenant authorization.
