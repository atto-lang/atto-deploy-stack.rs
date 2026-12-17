(set-logic QF_LIA)
; pending=0 accepted=1 running=2 converged=3 failed=4
(declare-const old Int)
(declare-const requested Int)
(declare-const rid Int)
(declare-const ts Int)
(assert (and (<= 0 old) (<= old 4) (<= 0 requested) (<= requested 4)))
(define-fun receipt () Bool (and (> rid 0) (> ts 0) (<= ts 9223372036854775807)))
(define-fun edge () Bool (or (and (= old 0) (= requested 4)) (and (= old 1) (or (= requested 2) (= requested 3) (= requested 4))) (and (= old 2) (or (= requested 3) (= requested 4)))))
(define-fun progress () Bool (or (= requested 2) (= requested 3)))
(define-fun admit () Bool (and edge (or (not progress) receipt)))
(define-fun next () Int (ite admit requested old))
; No generic acceptance publication.
(push)(assert (and (distinct old 1) (= next 1)))(check-sat)(pop)
; No new successful progress without receipt.
(push)(assert (and (distinct next old) (or (= next 2) (= next 3)) (not receipt)))(check-sat)(pop)
; Terminal states cannot reopen.
(push)(assert (and (or (= old 3) (= old 4)) (distinct next old)))(check-sat)(pop)
; State order is monotonic.
(push)(assert (< next old))(check-sat)(pop)
; Failure remains available for legacy rows.
(push)(assert (and (<= 0 old) (<= old 2) (= requested 4) (not (= next 4))))(check-sat)(pop)
; A valid accepted operation can progress.
(push)(assert (and (= old 1) (= requested 2) receipt (not (= next 2))))(check-sat)(pop)
; Negative controls: generic acceptance, unguarded progress, reopened terminal.
(push)(assert (and (= old 0) (= requested 1) (not receipt)))(check-sat)(pop)
(push)(assert (and edge progress (not receipt)))(check-sat)(pop)
(push)(assert (and (= old 3) (= requested 2) receipt))(check-sat)(pop)
