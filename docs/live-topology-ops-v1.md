# Live operator commands (draft)

Use ATTO_CONTROL_URL and ATTO_CONTROL_TOKEN, never command-line credentials. Commands: inspect PROCESS, operation OPERATION, deploy PROCESS REQUEST.json, scale PROCESS GROUP REQUEST.json, restart PROCESS REQUEST.json. Mutation JSON is the exact protocol-v2 request with explicit generation and stable idempotency key. Optional fields must be explicitly null when absent. On ambiguous failures preserve the original request and key; acceptance is not convergence. No automatic retries. No rollback command until the runtime has a durable version/ownership contract. HTTPS or literal loopback HTTP only; no redirects or system proxy. Response cap 1 MiB. The migration model is an abstract bounded safety check, not a distributed implementation or liveness proof.

## Recover an operation after a lost response

Use `atto-topology operation-key KEY` to resolve the caller's original idempotency key. The authenticated GET `/api/v2/operations/by-key/{key}` is read-only and uses the unique durable ledger index. A missing local record does not prove that an external side effect did not occur. Never generate a replacement key solely because a lookup failed. This is local-ledger recovery, not provider reconciliation, and uses the current shared operator credential rather than tenant RBAC.
