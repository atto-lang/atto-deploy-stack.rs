# Failure-domain placement and live actor upgrades

Status: proposed; not implemented or qualified.

## Scope

Define desired replica count, anti-affinity, quorum-aware rollout, drain, checkpoint, compatibility validation and fenced leadership transfer. Control plane requests authenticated and idempotent; expose actor count, memory, lag, epoch and readiness. Abort rollout on lost quorum; rollback only with compatible schema.

## Acceptance criteria

Test node loss during upgrade, incompatible migration, duplicate scale request and unauthorized control operation.

## Integration

Coordinate with atto-spec, atto-common-source, atto-durable-objects.atto, atto-db, atto-deploy-stack.rs, atto-formal-verification and atto-compilers-parity-testing. Preserve bounded memory, cancellation cleanup and zero-GC-capable AOT where applicable. No production guarantee until implementation and exact-head qualification.
