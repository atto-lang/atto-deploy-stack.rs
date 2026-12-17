(set-logic QF_LIA)
; controller phases: idle=0 starting=1 live=2 stopping=3
; provider live bit: 0=dead,1=live. Acknowledgements are trusted provider evidence.
(declare-const c Int)
(declare-const p Int)
(declare-const phase Int)
(declare-const live Int)
(declare-const e Int)
(declare-const action Int)
(define-fun max-e () Int 9223372036854775807)
(define-fun inv ((c Int)(p Int)(phase Int)(live Int)) Bool
 (and (<= 0 p) (<= p c) (<= c max-e) (<= (- c p) 1)
      (<= 0 phase) (<= phase 3) (<= 0 live) (<= live 1)
      (=> (< p c) (= live 0))
      (=> (= phase 0) (and (= c p) (= live 0)))
      (=> (= phase 2) (and (= c p) (= live 1)))
      (=> (> phase 0) (> c 0))))
(assert (inv c p phase live))
; actions 0 allocate, 1 retire, 2 start_ack, 3 stop_ack, 4 provider start, 5 provider stop
(define-fun alloc () Bool (and (= action 0) (= phase 0) (< c max-e)))
(define-fun retire () Bool (and (= action 1) (or (= phase 1) (= phase 2))))
(define-fun start-ack () Bool (and (= action 2) (= phase 1) (= e c) (= e p) (= live 1)))
(define-fun stop-ack () Bool (and (= action 3) (= phase 3) (= e c) (= e p) (= live 0)))
(define-fun new-start () Bool (and (= action 4) (> e 0) (<= e c) (= e (+ p 1)) (= live 0)))
(define-fun stop-authorized () Bool (and (> e 0) (<= e c) (or (< e c) (= phase 0) (= phase 3))))
(define-fun new-stop () Bool (and (= action 5) stop-authorized (= e (+ p 1)) (= live 0)))
(define-fun same-stop () Bool (and (= action 5) stop-authorized (= e p)))
(define-fun C () Int (ite alloc (+ c 1) c))
(define-fun P () Int (ite (or new-start new-stop) e p))
(define-fun Phase () Int (ite alloc 1 (ite retire 3 (ite start-ack 2 (ite stop-ack 0 phase)))))
(define-fun Live () Int (ite new-start 1 (ite (or new-stop same-stop) 0 live)))
; 1 initiation
(push)(assert (not (inv 0 0 0 0)))(check-sat)(pop)
; 2 induction
(push)(assert (not (inv C P Phase Live)))(check-sat)(pop)
; 3 tombstone cannot be resurrected by same epoch start
(push)(assert (and (= action 4) (= e p) (= live 0) (= Live 1)))(check-sat)(pop)
; 4 old provider command cannot change physical state
(push)(assert (and (or (= action 4) (= action 5)) (< e p) (or (distinct P p) (distinct Live live))))(check-sat)(pop)
; 5 stale acknowledgements cannot change controller phase
(push)(assert (and (or (= action 2) (= action 3)) (distinct e c) (distinct Phase phase)))(check-sat)(pop)
; 6 never allocate at exhaustion
(push)(assert (and (= c max-e) (distinct C c)))(check-sat)(pop)
; 7 no retirement ack before provider tombstone
(push)(assert (and (= action 3) (= phase 3) (or (distinct p c) (= live 1)) (= Phase 0)))(check-sat)(pop)
; negative controls: same-epoch resurrection, unchecked stop acknowledgement, stale callback
(push)(assert (and (= phase 0) (> p 0) (= e p) (= live 0) (not (inv c p phase 1))))(check-sat)(pop)
(push)(assert (and (= phase 3) (= p c) (= live 1) (not (inv c p 0 live))))(check-sat)(pop)
(push)(assert (and (= phase 1) (< e c) (= p (- c 1)) (not (inv c p 2 live))))(check-sat)(pop)
