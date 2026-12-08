# Ballot allocation v10

A ballot is (round << 16) | proposer, with round in 1..2^48-1 and proposer in 1..65535. A deployment authority assigns unique proposer IDs within one fixed acceptor domain. IDs must not be reused or provisioned twice within that domain.

For bound = max(last, floor), write bound = 65536*q + s. Every valid ballot of proposer p has form 65536*r+p. The smallest valid r is q when q>0 and p>s; otherwise it is q+1. If that r exceeds 2^48-1 no candidate exists. Therefore the result is strictly greater than both inputs, minimal for its suffix, and cannot overflow. Distinct proposer IDs have distinct low bits; for a single proposer serialized commit-before-return makes allocated values strictly increasing. These claims depend on external unique enrollment and intact durable state.

The SQLite allocator is not a proposer protocol. It does not reserve proposal values, authenticate peer floors, protect valid old snapshots or cloned stores, verify certificates or perform consensus. Never issue a different proposal for a previously allocated ballot.

Evidence: local independent Python reference explored 15,104 valid reduced-domain cases and executed 256 concurrent allocations plus two subprocess crash points. Host arithmetic comparisons used 5,004 deterministic boundary/random inputs each in GCC, Clang+UBSan, Java and Node. These are not Atto compiler executions, nor native Rust tests. Published Python reference differs from the local run by stricter invalid-zero-round validation (reduced-domain cases use only valid previous ballots). Native Rust qualification remains pending.
