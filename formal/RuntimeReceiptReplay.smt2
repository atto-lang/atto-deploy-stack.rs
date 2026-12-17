(set-logic QF_LIA)
(declare-const status Int)
(declare-const old-id Int)
(declare-const old-time Int)
(declare-const incoming-id Int)
(declare-const incoming-time Int)
(declare-const version Int)
(define-fun max-time () Int 9223372036854775807)
(assert (and (<= 0 status) (<= status 4) (>= old-id 0)
             (<= 0 old-time) (<= old-time max-time)
             (= (= old-id 0) (= old-time 0))
             (=> (= status 0) (= old-id 0))
             (=> (and (<= 1 status) (<= status 3)) (> old-id 0))))
(define-fun valid () Bool (and (= version 2) (> incoming-id 0) (> incoming-time 0) (<= incoming-time max-time)))
(define-fun publish () Bool (and valid (= status 0)))
(define-fun replay () Bool (and valid (<= 1 status) (<= status 3) (= old-id incoming-id) (= old-time incoming-time)))
(define-fun next-status () Int (ite publish 1 status))
(define-fun next-id () Int (ite publish incoming-id old-id))
(define-fun next-time () Int (ite publish incoming-time old-time))
; 1: Publication preserves receipt invariants.
(push)(assert (or (< next-status 0) (> next-status 4) (< next-id 0) (< next-time 0) (> next-time max-time) (not (= (= next-id 0) (= next-time 0))) (and (<= 1 next-status) (<= next-status 3) (= next-id 0))))(check-sat)(pop)
; 2: Non-pending state cannot be overwritten.
(push)(assert (and (not (= status 0)) (or (not (= next-status status)) (not (= next-id old-id)) (not (= next-time old-time)))))(check-sat)(pop)
; 3: Invalid acknowledgement cannot publish or replay.
(push)(assert (and (not valid) (or publish replay)))(check-sat)(pop)
; 4: Replay binds both identity fields.
(push)(assert (and replay (or (not (= old-id incoming-id)) (not (= old-time incoming-time)))))(check-sat)(pop)
; 5: Failed state cannot replay as accepted.
(push)(assert (and (= status 4) (or publish replay)))(check-sat)(pop)
; 6: Successful publication preserves exact incoming receipt.
(push)(assert (and publish (or (not (= next-status 1)) (not (= next-id incoming-id)) (not (= next-time incoming-time)))))(check-sat)(pop)
; 7: Publication and replay are mutually exclusive.
(push)(assert (and publish replay))(check-sat)(pop)
; Negative controls: remove timestamp, ID, and failed-state fences.
(push)(assert (and valid (= status 1) (= old-id incoming-id) (not (= old-time incoming-time))))(check-sat)(pop)
(push)(assert (and valid (= status 1) (= old-time incoming-time) (not (= old-id incoming-id))))(check-sat)(pop)
(push)(assert (and valid (= status 4) (= old-id incoming-id) (= old-time incoming-time)))(check-sat)(pop)
