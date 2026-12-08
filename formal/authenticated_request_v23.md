# Authenticated prepare requests v23

Fixed roster v3 additionally binds unique nonzero proposer IDs to distinct Ed25519 public keys, disallowing cross-role key reuse. The ballot suffix identifies the enrolled proposer. The allocator checks signer identity, durably reserves a ballot, then signs its prepare request; the acceptor verifies domain, roster, ballot and proposer signature before changing durable state and signs the committed reply afterward. Trust in provisioning and unique durable proposer identity remains necessary. Incoming phase-two accept is still a trusted transport boundary; full authentication, key rotation, proof of possession during enrollment, storage rollback resistance and multi-slot consensus are not implemented. Old roster commitments intentionally fail recovery; do not reset deployed stores.

Conflict resolution: #32 advanced from ca65ec585bac311263c62b31270dc518cfece6e6 to d330ca3c8d25b31029f0b5fdce78a4b35c5d0288. The one changed file formal/verify_multiprovider_sqlite.py was identical on the old base and #34; preserved the new parent blob 541edc3ac3692bf2e2e8154299ac45ffad610ed8 in commit 081f2d47dfb0b9270f93c3a206e0d17011c834d0. GitHub subsequently reported #34 mergeable on updated base. Parent test not executed in this pass.

Executed locally:
- v22 published script exact blob dfbb12add0173c88f82f1c8a034384eaee9f1fa9 reconstructed and verified with git hash-object; rerun 6,936 checks each Python and Node, 36 matching signatures. Prior discrepancy resolved for historical v2 reference.
- v23 exact script blob 63665de5b35a6f07178dd1d874a90e8cf9db90bb: 4,536 checks each Python and Node (28 valid, 4,508 negative); 28 matching signatures; v3 fingerprint and request signature pinned in Rust.
- Bounded abstract admission model: 38 states, 75 transitions, zero violations; four mutants (ignore domain, roster, key; early reply) each produced 19 violations. Assumes perfect authentication and atomic storage, not a cryptographic proof.
- Native Rust compiler and Cargo absent locally. Authored Rust regressions not compiled. No actual Atto guest execution or compiler repository changes.

Previous head CI queued/pending at initial check. No verified destination-specific private-source clearance for previously successful synthetic alternate carrier. No private export or production merge.
