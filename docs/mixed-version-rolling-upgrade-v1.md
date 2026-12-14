# Mixed-version rolling upgrade v1 (proposed)

Status: proposal (roadmap item 46). Extends `hot-upgrade-v1.md`, which
deliberately scoped mixed-version mailbox compatibility and arbitrary ABI
migrations out of the single-node upgrade contract. This document specifies
the distributed layer: how a fleet upgrades while nodes run different
versions, and how a failed wave rolls back across nodes.

## 1. Compatibility envelope

Every deployed artifact publishes a **compatibility receipt**:

- `codeRevision` — exact immutable artifact bytes (verified before load).
- `abiEpoch` — monotonically increasing integer; bumps only on changes the
  mailbox, CONTROL or capability ABI admits under an envelope rule.
- `stateSchema` — version of the durable state schema the actor set reads/writes.
- `protocolVersion` — actor protocol/typestate identity for message endpoints.

Two nodes may exchange messages iff their receipts **intersect**: for each
field, at least one version each side accepts. Intersection is computed at
the mailmen admission gate, not at send time; a send to a non-intersecting
peer is parked, not rejected, and the parking reason is a topology event.

Rules:

1. `abiEpoch` intersection is mandatory (messages, CONTROL, capabilities).
2. `protocolVersion` mismatch is an error unless the protocol declares a
   forward-compatible extension slot.
3. `stateSchema` need only intersect *within* a replica group; cross-group
   state never merges without a migration (Section 4).

## 2. Upgrade waves and the authenticated agent

A rolling upgrade is sequenced by the supervisor as **waves**:

- Each wave names a subset of supervisor-managed replicas/partitions and a
  target artifact with its compatibility receipt.
- A wave is executed by a **deployment agent**: an authenticated control-plane
  principal with (a) read access to the wave's current inventory, (b) write
  access to the wave's destination fence, and (c) a per-wave capability grant
  recorded in the topology manifest. Agents are short-lived; credentials are
  scoped to one wave, never fleet-wide.
- Concurrent waves must not overlap in supervisor trees (availability budget
  from `hot-upgrade-v1.md`), and each wave's admission re-runs offline
  preflight against the *live* mixed-version envelope, not just the target.

## 3. Rollback across nodes

Rollback is a forward operation at a higher epoch pointing to a known prior
artifact (same rule as single-node rollback), extended to the fleet:

1. A wave rolls back **atomically at the wave boundary**: either every node in
   the wave has published the rollback artifact or none has, gated by the
   durable destination fence.
2. Nodes that already accepted messages under the new artifact keep their
   mailbox history; rollback re-admits them under the prior receipt without
   draining peer mailboxes (parked messages resume when the envelope
   intersects again).
3. Epoch never rewinds: a rolled-back node's epoch stays ahead, so a later
   re-apply of the same artifact is a distinct operation with a distinct
   receipt.
4. Cross-wave rollback ordering is reverse-completion order, so no wave rolls
   back while a downstream wave still depends on its new envelope.

## 4. State migration

Durable state migrates per replica group, staged before the wave's live swap:

- The staging job writes the migration result as a new artifact bound to the
  target `stateSchema`, verified before publication.
- If a verified reverse migration exists, it is staged alongside, enabling
  Section 3 rollback without schema loss. If not, the wave is declared
  *rollback-limited*: it may roll back only while no new-schema write has
  been observed, and the supervisor reports this in the wave receipt.
- Migration jobs run under the same per-wave agent grant and report into the
  wave receipt.

## 5. Receipts and observability

Each wave emits a **wave receipt**: ordered node transitions, receipts
intersecting at every step, parked-message counts, fence generations and the
final mixed-version topology hash. The receipt binds to the exact artifact
bytes and agent grant; a wave receipt is revalidatable against a fresh
inventory read (no stale-head claims).

## 6. Conformance obligations

1. A mixed-envelope mailbox test: two nodes at non-intersecting receipts
   park and resume correctly.
2. An atomic wave-rollback test: interrupted wave leaves either all-old or
   all-rolled-back, verified via fence generations.
3. An epoch-monotonicity test across re-apply.
4. A rollback-limited schema test: wave blocks its own rollback after the
   first new-schema write, with a diagnostic.

## 7. Out of scope

- Arbitrary (non-envelope) ABI migrations between distant epochs.
- Cross-fleet upgrades (two topologies exchanging messages) — future work;
  the receipt format is designed to extend.