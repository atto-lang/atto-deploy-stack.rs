# Integration v18 qualification

Base: #34 at 0c0fcad7f067f1112399c0aae53e083d7eabaa19.
Preserves membership and earlier quorum work, imports #37 at 320d972037a63f3690f3519162b3e33e8cd54740 and the unique owner-only storage and independent async model from #35 at 7cd4d9e246a612231a588330e7880b64a1f04e01. Shared identical quorum transition/schema/reference blobs retained. #35 async variant preserved as verify_async_quorum_durable.mjs; both executed by future CI. Proposer and acceptor share the Unix private-path policy; provisioning rejects existing sidecars, opens exclusively, and uses owner-only file creation. Requires trusted parent and ancestors and no hostile same-UID process; no valid-snapshot rollback defense. Other OS persistence paths fail closed. No production transport changes.

Executed in this pass:
- Composed bounded JS model: 5,744 reachable states, 13,232 transitions, no violation; 5/5 mutants detected (stop at first counterexample). Single slot, two unique ballots, fixed three-node membership, atomic durable transitions, non-Byzantine nodes. No liveness claim.
- Independent Unix/SQLite 3.46.1 path admission reference: 24 checks on real filesystem objects. Not native Rust execution.
- Local Clang wasm32 and Node differential test: 6,144 full-width acceptor cases; 832 signed-comparison mutant differences. Exact input Git blob hashes verified: quorum_width.c 3e813b0a00825aca0ce4bff66c0d471706705e30; verify_quorum_width.mjs 462605f6ab39816143dd62f2839005f6fe33a9dc. Wasm SHA-256 4638e2a8c9a167051c200e09ddcb100eee4dad793e8231043432a3ec0f65d7c4. This is standalone host/reference Wasm, not an Atto-compiled guest.

Native Rust compilation, formatting, clippy, entire integration CI, independent reviews and actual Atto backend qualification remain outstanding. #35 and #37 remain open until their unique content and dependent branches are qualified and dispositions reviewed. No private source export.
