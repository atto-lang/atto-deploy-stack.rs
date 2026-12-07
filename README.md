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
- Include process identity, a fresh per-start process-incarnation UUID, and actor generation in inspection and mutation requests.
- Use protocol/API v2; stale process-incarnation commands must be rejected with HTTP 409 before side effects.
- Scaling uses desired replicas for a supervisor-managed group and requires the runtime to validate group semantics.
- A successful control-plane response means the runtime acknowledged the command, not that the requested state has already converged.

## Status

This repository is being bootstrapped. The first milestone now includes the typed process-management contract, a local operator console, and the first transport/API hardening passes. Distributed placement, rollout orchestration, durable desired state, and autoscaling follow only after runtime capabilities are specified and tested.

See [docs/architecture.md](docs/architecture.md) and [docs/runtime-protocol.md](docs/runtime-protocol.md).


## Durable operations and audit

The control plane stores scale, deploy, and actor-restart intents in SQLite before dispatching v2 runtime commands. Configure the database with `ATTO_CONTROL_LEDGER_PATH` (default `./var/atto-control.sqlite3`). The ledger uses WAL mode and `synchronous=FULL`; use SQLite-aware backup tooling for a live database.

Authenticated v2 read APIs expose `GET /api/v2/operations/{operation_id}` and `GET /api/v2/audit/events?limit=50`. The operator console shows recent operations and audit events. The ledger target and SHA-256 command fingerprint include the expected process-generation UUID, so a retry cannot silently bind to a new process boot.

A durable control-plane intent does not itself prove that the runtime accepted or converged the command. Runtime receipts and later reconciliation are distinct states. The local MVP still uses a shared bearer token, so principal attribution is `shared-token:local-operator`, not an individual identity. RBAC and tenant isolation are future work.
