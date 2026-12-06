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

## Operations roadmap

- [Architecture](docs/architecture.md)
- [Runtime control protocol v1](docs/runtime-protocol.md)
- [Operational observability, SLOs, and audit trail v1 proposal](docs/proposals/operational-observability-slo-audit-v1.md)
- [Failure-domain placement and live actor upgrades proposal](docs/proposals/nonstop-fault-tolerance-v1.md)
