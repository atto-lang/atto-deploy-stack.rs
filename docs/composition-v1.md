# Composition v1: offline inspection and convergence planning

This proposed operator interface consumes supplied JSON, not live authenticated
runtime inventory. It does not invoke a loader or perform deployment operations.
Use `atto-topology composition-status SNAPSHOT.json` and
`atto-topology composition-plan PLAN.json`. Input is bounded by the existing
256 KiB reader. All counters in this interface are canonical decimal strings.
The descriptor digest matches the shared host-reference fixture in
atto-hot-loading-tests #25. It binds thirteen fields per component, not full
runtime topology or actual artifact attestation.

Snapshot fields: boot (32 nonzero lowercase hex digits), epoch (u64 decimal),
active ({id, components}), retained (array of {epoch, composition, pins}), staged
(boolean). A component has id, repository, commit, tree, artifact, dependencies,
abi, state, protocol, control, capability, profile, featureVersion, matching
the shared canonical reference. A plan additionally supplies target components,
mode (strict or semantic), pinned_ids, bootstrap_ids, rules and floors. Rules
contain consumer, provider, when, min, max and kind (requires/conflicts).
Floors are an array of [component ID, minimum version] pairs. Unknown fields
and duplicate typed fields fail closed. Supplied policy is not an authority.

The plan reports descriptor replacements, explicit bootstrap exclusions,
retained provenance, pin and policy blockers and old epoch drain requirements.
It never reports physical convergence. The snapshot does not carry retained
component descriptors, so their policy compliance is not verified. Runtime
inventory adapters must bind snapshot, policy, process boot and epochs under
one lifecycle authority, and recheck admission at publication. The current
component universe must match the target (component ID, repository, profile).
No live route, authorization, solver search, registry mutation or backend
execution is included. This is the first typed operator integration slice.
