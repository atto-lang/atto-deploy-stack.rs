# Architecture

## Components and trust boundaries

```text
Operator browser / CLI / SDK
          |
          | HTTPS (remote) or loopback HTTP + Bearer operator token
          v
  atto-control-plane (Rust)
          |
          | HTTPS (remote) or loopback HTTP + separate runtime token
          v
 Atto runtime process-local control endpoint
          |
          v
 Supervisor / actor groups / actor registry / allocator accounting
```

The control plane is deliberately not an actor scheduler. It authenticates operators, validates requests, routes commands to a selected process, and renders observations. The runtime remains authoritative for actor lifecycle, supervisor policy, mailbox admission, placement, and state.

## Repository boundary

This repository owns the management API, operator console, runtime transport, and shared wire contract. Compiler/runtime repositories own low-overhead instrumentation and the process-local adapter. Backend-specific allocator details must not leak into the wire schema; each backend maps its native measurements to the common contract.

## Runtime registration

Set `ATTO_RUNTIME_ENDPOINTS` to a comma-separated list of `process-uuid=url` entries. Example:

```sh
ATTO_RUNTIME_ENDPOINTS="11111111-1111-4111-8111-111111111111=http://127.0.0.1:7444/"
```

Use a separate random credential for `ATTO_RUNTIME_TOKEN`. Loopback HTTP is intended only for local development; remote runtime endpoints must use HTTPS. The runtime adapter must validate that the process ID in its snapshot matches the endpoint's configured identity.

## Scaling semantics

A scale request changes the desired replica count of a named supervisor-managed group. The runtime must reject scaling a singleton or unmanaged stateful group unless it can prove a safe transition. Partitioned groups require an explicit partition rebalance protocol. Stateless groups may create or stop instances subject to supervisor policy.

The control plane returns an operation acknowledgement. It does not report convergence until later snapshots show ready replicas matching the desired count. A command acknowledgement is not a guarantee that all requested replicas are already running.

## Future work

1. Runtime adapters in all Atto backends, with consistent process and actor snapshots.
2. Durable operation records and audit events.
3. Event streaming for push updates instead of polling.
4. Placement and cluster scheduling.
5. Partition migration, draining, and rolling deployments.
6. Autoscaling after stable latency, mailbox, CPU, and memory signals exist.
7. Per-principal RBAC, short-lived credentials, and audit retention for multi-operator deployments.


## Console asset security

The operator console is served from the control plane's same origin. HTML, CSS, and JavaScript are separate static assets; inline script and style blocks/attributes are not permitted. The HTML response enforces a restrictive Content Security Policy with `script-src 'self'`, `style-src 'self'`, and `connect-src 'self'`. Static assets are served with explicit content types, `X-Content-Type-Options: nosniff`, `Cross-Origin-Resource-Policy: same-origin`, and `Cache-Control: no-store`.

The console stores its operator bearer credential only in the current tab's session storage. It never places the credential in a URL or sends it to a different origin.


## Process incarnation safety

The runtime generates a fresh random `process_generation` UUID at every process start. It is distinct from the stable process ID and is returned in every process snapshot and actor page. Atto Console includes the currently observed value in actor-list queries and all deployment, scale, and restart commands.

The control protocol is versioned as v2 because the process-generation precondition is mandatory. A runtime must reject stale-generation mutations before doing any work, using HTTP 409 and `stale_process_generation`. The control plane preserves that status and error code instead of translating it into a generic gateway failure. This prevents a command prepared against an old process lifetime from being reinterpreted against a restarted process whose actor/group generation counters may have restarted.
