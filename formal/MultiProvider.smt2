(set-logic QF_LIA)
; Two fixed providers, trusted identity-bound ACKs and activation certificate.
(declare-const a Int)(declare-const b Int)
(declare-const p Int)(declare-const q Int)
(declare-const x Int)(declare-const y Int)
(declare-const t Int)(declare-const op Int)(declare-const who Int)
(declare-const auth Bool)
(define-fun M () Int 9223372036854775807)
(define-fun inv ((a Int)(b Int)(p Int)(q Int)(x Int)(y Int)) Bool
 (and (<= 1 a) (<= a M) (or (= b 0) (and (= b (+ a 1)) (<= b M)))
      (<= a p) (<= a q) (<= p (ite (= b 0) a b)) (<= q (ite (= b 0) a b))
      (or (= x 0) (and (> b 0) (= x b) (= p b)))
      (or (= y 0) (and (> b 0) (= y b) (= q b)))))
(assert (inv a b p q x y))
(define-fun prep () Bool (and auth (= op 0) (= t a) (= b 0) (< a M)))
(define-fun fp () Bool (and auth (= op 1) (= who 0) (> b 0) (= t b) (< p t)))
(define-fun fq () Bool (and auth (= op 1) (= who 1) (> b 0) (= t b) (< q t)))
(define-fun xp () Bool (and auth (= op 2) (= who 0) (> b 0) (= t b) (= p t)))
(define-fun yq () Bool (and auth (= op 2) (= who 1) (> b 0) (= t b) (= q t)))
(define-fun act () Bool (and auth (= op 3) (> b 0) (= t b) (= x b) (= y b)))
(define-fun admit () Bool (and auth (= op 4) (<= t a) (or (and (= who 0) (= t p)) (and (= who 1) (= t q)))))
(define-fun A () Int (ite act b a))
(define-fun B () Int (ite act 0 (ite prep (+ a 1) b)))
(define-fun P () Int (ite fp t p))
(define-fun Q () Int (ite fq t q))
(define-fun X () Int (ite (or act prep) 0 (ite xp t x)))
(define-fun Y () Int (ite (or act prep) 0 (ite yq t y)))
; initiation, induction, monotonicity
(push)(assert (not (inv 1 0 1 1 0 0)))(check-sat)(pop)
(push)(assert (not (inv A B P Q X Y)))(check-sat)(pop)
(push)(assert (or (< A a) (< P p) (< Q q)))(check-sat)(pop)
; activation requires every installed fence and identity-bound acknowledgement
(push)(assert (and act (or (distinct p b) (distinct q b) (distinct x b) (distinct y b))))(check-sat)(pop)
; only currently active term admitted; local fence equality mandatory
(push)(assert (and admit (distinct t a)))(check-sat)(pop)
(push)(assert (and admit (or (and (= who 0) (distinct t p)) (and (= who 1) (distinct t q)))))(check-sat)(pop)
; unauthenticated requests cannot mutate or be admitted
(push)(assert (and (not auth) (or admit (distinct A a) (distinct B b) (distinct P p) (distinct Q q) (distinct X x) (distinct Y y))))(check-sat)(pop)
; ACK only updates its own identity, and stale ACKs cannot set either
(push)(assert (and (= op 2) (or (and (= who 0) (distinct Y y)) (and (= who 1) (distinct X x)) (and (distinct t b) (or (distinct X x) (distinct Y y))))))(check-sat)(pop)
; exhaustion
(push)(assert (and (= a M) (or (distinct A a) (distinct B b))))(check-sat)(pop)
; mutants: single ACK, uninstalled ACK, pending command, missing authentication
(push)(assert (and (> b 0) (= x b) (= q a) (not (inv b 0 p q 0 0))))(check-sat)(pop)
(push)(assert (and (> b 0) (= p a) (not (inv a b p q b y))))(check-sat)(pop)
(push)(assert (and (> b 0) (= p b) (= t p) (> t a)))(check-sat)(pop)
(push)(assert (and (not auth) (= op 4) (= who 0) (= t p) (<= t a)))(check-sat)(pop)
