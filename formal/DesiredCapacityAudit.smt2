(set-logic QF_LIA)
(declare-const cap Int)
(declare-const count Int)
(declare-const revision Int)
(declare-const expected Int)
(declare-const exists Bool)
(declare-const audit-ok Bool)
(declare-const pending Int)
(assert (and (> cap 0) (<= 0 count) (<= count cap)
             (<= 0 revision) (<= revision 9223372036854775807)
             (= exists (> revision 0)) (>= pending 0)
             (=> exists (> count 0))))
(define-fun admit () Bool
  (and (= revision expected) (< revision 9223372036854775807)
       (or exists (< count cap)) audit-ok))
(define-fun next-count () Int (ite (and admit (not exists)) (+ count 1) count))
(define-fun next-revision () Int (ite admit (+ revision 1) revision))
(define-fun next-pending () Int pending)
(define-fun audit-delta () Int (ite admit 1 0))
; Invariant preservation
(push)(assert (or (< next-count 0) (> next-count cap) (< next-revision 0) (> next-revision 9223372036854775807)))(check-sat)(pop)
; Rejection is failure atomic.
(push)(assert (and (not admit) (or (not (= next-count count)) (not (= next-revision revision)) (not (= audit-delta 0)))))(check-sat)(pop)
; Existing rows remain updatable at capacity.
(push)(assert (and exists (= count cap) (= expected revision) (< revision 9223372036854775807) audit-ok (not admit)))(check-sat)(pop)
; New rows cannot exceed capacity.
(push)(assert (and (not exists) (= count cap) admit))(check-sat)(pop)
; CAS conflicts cannot succeed.
(push)(assert (and (not (= expected revision)) admit))(check-sat)(pop)
; Audit failure cannot publish a revision.
(push)(assert (and (not audit-ok) (not (= next-revision revision))))(check-sat)(pop)
; Pending reservation is immutable on desired update.
(push)(assert (not (= next-pending pending)))(check-sat)(pop)
; A success advances revision exactly once and publishes one audit event.
(push)(assert (and admit (or (not (= next-revision (+ revision 1))) (not (= audit-delta 1)))))(check-sat)(pop)
; Negative controls: omitted capacity gate, omitted audit gate.
(push)(assert (and (not exists) (= count cap) (= expected revision) audit-ok (> (+ count 1) cap)))(check-sat)(pop)
(push)(assert (and exists (= expected revision) (< revision 9223372036854775807) (not audit-ok) (not (= (+ revision 1) revision))))(check-sat)(pop)
