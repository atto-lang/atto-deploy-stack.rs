# Control plane security

Normative proposed security gates; not implementation evidence.

Require mutual authentication, per-tenant RBAC, replay-resistant request IDs and immutable audit records. Enforce replica anti-affinity and quorum before every rollout step; reject stale desired-state revisions. Redact credentials and actor payloads from telemetry.

Acceptance: executable positive and negative controls, exact-head CI, no unsupported capability reported as pass.
