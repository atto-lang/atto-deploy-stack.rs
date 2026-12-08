# Immutable proposal v11

Within one fixed, externally enrolled single-slot domain, reserve a ballot durably, complete phase one and select a safe value, then bind that ballot/value before phase two. Only the returned immutable BoundProposal is eligible for phase-two transport; no transport integration or phase-one verification is implemented. A later allocation atomically discards the previous binding and permanently disallows rebinding that ballot. Already returned older tokens can be delayed/replayed with their original value; acceptor promise checks remain necessary.

Storage changes are draft-only: v10 databases without bound_value fail recovery rather than silently migrating or erasing historical state. Do not recreate a deployed database. Externally unique enrollment, nonrollback storage and trusted filesystem are required.

Executed: bounded JS model 196 states/425 transitions, 0 violations, 5/5 defective variants detected; independent Python SQLite 3.46.1 reference 156 differential cases, 64 conflicting-bind races, 64 allocation/bind races, two actual subprocess crash points. Nine portable vectors checked in JS. Rust tests authored, not compiled.

Overlap: #36 remains the parent; #34 integrates earlier quorum and membership fences; #35 independently adds owner-only persistence hardening and needs semantic integration before production qualification. Do not discard either improvement. #32 is complementary supervisor membership admission, not a proposal binding implementation. Broader overlap disposition and review remain incomplete. No private transfer, no guest parity claim.
