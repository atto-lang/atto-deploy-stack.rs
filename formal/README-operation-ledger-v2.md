# Operation ledger v2 formal model

The executable model in `verify_operation_ledger_v2.py` exhaustively checks the finite abstract policy used by the v2 control-plane ledger.

## State space

- Operation statuses: pending, accepted, running, converged, failed.
- Outcomes: accepted receipt, definitive runtime rejection, and uncertain transport/5xx outcome.
- Request identity: command kind, target, process-generation UUID abstraction, and payload.
- Runtime admission: expected process generation versus the current process generation.

## Checked invariants

1. Only the declared forward state transitions are admitted; converged and failed are terminal.
2. An uncertain outcome never advances or regresses the operation state.
3. A late timeout cannot replace accepted or failed state.
4. A late definitive rejection cannot overwrite an accepted/running/converged operation.
5. A repeated definitive rejection is idempotent.
6. The idempotency key maps to one canonical command tuple; changing the process generation changes command identity.
7. Dispatch is admitted only when both generations are nonzero and equal.
8. Every serialized arrival ordering of the finite concurrent-admission fixture produces one operation ID for the shared key and rejects conflicting commands.

The model deliberately uses a finite abstraction and exhaustive enumeration. It is not a proof of the Rust implementation, SQLite durability, runtime-side receipt persistence, distributed consensus, or compiler/backend parity. Those require their own executable integration and fault-injection evidence.

## Run

```sh
python3 formal/verify_operation_ledger_v2.py
```

Expected output contains five `FORMAL_MODEL|...|PASS` obligations and a total case count.
