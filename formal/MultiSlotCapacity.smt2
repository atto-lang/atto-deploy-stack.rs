(set-logic QF_LIA)
; Single serialized authority, selected slot plus other slots.
(declare-const term Int)
(declare-const expected-term Int)
(declare-const epoch Int)
(declare-const expected-epoch Int)
(declare-const phase Int)
(declare-const other-global Int)
(declare-const other-group Int)
(declare-const global-cap Int)
(declare-const group-cap Int)
(declare-const action Int)
(define-fun max-id () Int 9223372036854775807)
(define-fun occupied ((p Int)) Int (ite (= p 0) 0 1))
(define-fun inv ((t Int)(e Int)(p Int)) Bool
 (and (> t 0) (<= t max-id) (<= 0 e) (<= e max-id)
      (<= 0 p) (<= p 3) (=> (> p 0) (> e 0))
      (<= 0 other-group) (<= other-group other-global)
      (> global-cap 0) (> group-cap 0)
      (<= (+ other-global (occupied p)) global-cap)
      (<= (+ other-group (occupied p)) group-cap)))
(assert (inv term epoch phase))
; 0 takeover, 1 allocate, 2 start ack, 3 retire, 4 stop ack
(define-fun authorized () Bool (= term expected-term))
(define-fun matched () Bool (and authorized (= epoch expected-epoch)))
(define-fun takeover () Bool (and (= action 0) authorized (< term max-id)))
(define-fun allocate () Bool (and (= action 1) matched (= phase 0) (< epoch max-id) (< other-global global-cap) (< other-group group-cap)))
(define-fun start () Bool (and (= action 2) matched (= phase 1)))
(define-fun retire () Bool (and (= action 3) matched (or (= phase 1) (= phase 2))))
(define-fun stop () Bool (and (= action 4) matched (= phase 3)))
(define-fun T () Int (ite takeover (+ term 1) term))
(define-fun E () Int (ite allocate (+ epoch 1) epoch))
(define-fun P () Int (ite allocate 1 (ite start 2 (ite retire 3 (ite stop 0 phase)))))
; invariant preservation for arbitrary capacities and other-slot counts
(push)(assert (not (inv T E P)))(check-sat)(pop)
; stale term cannot mutate any state
(push)(assert (and (not authorized) (or (distinct T term) (distinct E epoch) (distinct P phase))))(check-sat)(pop)
; stale slot identity cannot mutate a slot, including allocation
(push)(assert (and (distinct epoch expected-epoch) (or (distinct E epoch) (distinct P phase))))(check-sat)(pop)
; retirement preserves occupied quota
(push)(assert (and retire (distinct (occupied P) (occupied phase))))(check-sat)(pop)
; only matching stop acknowledgement releases capacity
(push)(assert (and (< (occupied P) (occupied phase)) (not stop)))(check-sat)(pop)
; exhausted IDs never wrap
(push)(assert (or (and (= term max-id) (distinct T term)) (and (= epoch max-id) (distinct E epoch))))(check-sat)(pop)
; takeover does not alter slot state
(push)(assert (and takeover (or (distinct E epoch) (distinct P phase))))(check-sat)(pop)
; successful allocation increments epoch exactly once
(push)(assert (and allocate (distinct E (+ epoch 1))))(check-sat)(pop)
; negative controls: ignore global cap, group cap, old term, early release
(push)(assert (and (= phase 0) (= other-global global-cap) (< other-group group-cap) (not (inv term (+ epoch 1) 1))))(check-sat)(pop)
(push)(assert (and (= phase 0) (= other-group group-cap) (< other-global global-cap) (not (inv term (+ epoch 1) 1))))(check-sat)(pop)
(push)(assert (and (= phase 3) (distinct term expected-term) (= epoch expected-epoch)))(check-sat)(pop)
(push)(assert (and retire (= (occupied 0) 0) (= (occupied phase) 1)))(check-sat)(pop)
