# Runtime response hardening and supervisor rollout gates

The v2 control plane is authoritative only for durable intent and audit; the runtime supervisor owns actor state. An invalid/oversized/truncated response cannot prove nonapplication. HTTP 408/429 remain uncertain even with a nonretryable body; other well-formed nonretryable 4xx are definitive only under the authenticated runtime contract (the adapter must reject before mutation). Retry using the same idempotency key. Responses are limited to 4 MiB before deserialization; larger actor inventories require pagination.

Backend qualification: Java, Rust, LLVM, .NET, Cranelift, Wasm, JS, Forge and Wasmtime must independently demonstrate process incarnation, actor incarnation, expected group generation, durable runtime receipt and same-key replay, no mutation on definitive rejection, and readiness convergence. No unsupported adapter is a pass.

Next rollout gates: quorum and anti-affinity before each supervisor action; generation-fenced drain and checkpoint; schema compatibility before upgrade/rollback; stale desired state rejection; authenticated principal and tenant binding. These are requirements, not implemented behavior. No live scale demonstration or backend qualification claimed.

Integrated #9 (listener profile), #10 (telemetry), #11 (offline topology validation) and #12 (bounded response accumulation). The response decoder retains #12's checked subtraction and #2's unknown-outcome classification. Offline manifest acceptance is not runtime authorization or live deployment evidence.
