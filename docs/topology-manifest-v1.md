# Topology manifest v1 (offline planning)

The `atto-topology` Rust binary validates desired state; it does not deploy, inspect live processes or claim convergence. Run `cargo run -p atto-control-plane --bin atto-topology -- plan examples/topologies/modular-monolith.json`. The existing server now needs `--bin atto-control-plane` when invoked via cargo run.

Profile restrictions are conservative v1 admission policy, not universal definitions: monolith = one process; service-based and SOA = at least two; microservices = distinct process per group; hybrid = both colocated and remote groups. SOA requires a named contract per group; names do not establish actual wire compatibility. Dependencies represent startup prerequisites, not arbitrary message flow. Cyclic prerequisites are rejected. Memory limits are explicit and multiplication/aggregation must not overflow; no actual placement capacity is claimed.

Zero replicas are rejected under current protocol v2. Singleton and unmanaged-state groups must have one replica. Partition migration, discovery, rollout, rollback and autoscaling require runtime capabilities, generation fencing, durable operation receipts and a reconciler. Never implement migration as a blind deploy+stop. Validate destination readiness and schema compatibility, durably fence source ownership before activating the destination, and recover or roll forward under ambiguity.

All nine compiler backends must implement the same runtime-control v2 protocol. An offline manifest pass is not evidence of runtime parity. No credentials or endpoints are stored in manifests.
