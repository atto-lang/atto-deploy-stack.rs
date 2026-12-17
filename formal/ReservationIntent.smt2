(set-logic QF_LIA)
(declare-const present Bool)
(declare-const key Int)
(declare-const revision Int)
(declare-const payload Int)
(declare-const given-key Int)
(declare-const given-revision Int)
(declare-const desired-revision Int)
(declare-const old-present Bool)
(declare-const old-payload Int)
(declare-const audit-ok Bool)
(assert (and (> desired-revision 0) (=> present (and (> key 0) (> revision 0) (<= revision desired-revision)))))
(define-fun match-ticket () Bool (and present (> given-key 0) (= given-key key) (= given-revision revision)))
(define-fun publish () Bool (and match-ticket (not old-present) audit-ok))
(define-fun replay () Bool (and match-ticket old-present (= old-payload payload)))
(define-fun next-present () Bool (or old-present publish))
(define-fun next-payload () Int (ite publish payload old-payload))
(define-fun audit-delta () Int (ite publish 1 0))
; Admission requires exact pending key and revision.
(push)(assert (and (not match-ticket) (or publish replay)))(check-sat)(pop)
; Existing intent cannot be overwritten.
(push)(assert (and old-present (or (not next-present) (not (= next-payload old-payload)))))(check-sat)(pop)
; Audit failure prevents new intent publication.
(push)(assert (and (not audit-ok) (not old-present) next-present))(check-sat)(pop)
; Publication copies immutable ticket payload.
(push)(assert (and publish (not (= next-payload payload))))(check-sat)(pop)
; Replay cannot append a new audit event.
(push)(assert (and replay (not (= audit-delta 0))))(check-sat)(pop)
; Publication always adds exactly one audit event.
(push)(assert (and publish (not (= audit-delta 1))))(check-sat)(pop)
; Replay must reject conflicting payload.
(push)(assert (and replay (not (= old-payload payload))))(check-sat)(pop)
; Negative controls: omit revision, audit, or payload equality.
(push)(assert (and present (= given-key key) (not (= given-revision revision)) (not old-present) audit-ok))(check-sat)(pop)
(push)(assert (and match-ticket (not old-present) (not audit-ok)))(check-sat)(pop)
(push)(assert (and match-ticket old-present (not (= old-payload payload))))(check-sat)(pop)
