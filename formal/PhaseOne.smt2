(set-logic QF_LIA)
; Cardinalities of two quorums in a fixed roster.
(declare-const n Int)(declare-const a Int)(declare-const b Int)(declare-const overlap Int)
(assert (and (<= 3 n) (<= n 31) (<= 0 a) (<= a n) (<= 0 b) (<= b n) (<= 0 overlap) (<= overlap a) (<= overlap b) (<= (- (+ a b) overlap) n)))
(push)(assert (and (> (* 2 a) n) (> (* 2 b) n) (= overlap 0)))(check-sat)(pop)
(push)(assert (and (>= (* 2 a) n) (>= (* 2 b) n) (= overlap 0)))(check-sat)(pop)
; One intersection acceptor, old vote and newer prepare, in either order.
(declare-const old Int)(declare-const newer Int)(declare-const reported Int)
(declare-const vote-before Bool)(declare-const promise-at-vote Int)
(assert (and (> old 0) (> newer old) (<= newer 18446744073709551615) (<= 0 reported) (<= reported newer) (<= 0 promise-at-vote)))
(define-fun legal-old-vote () Bool (<= promise-at-vote old))
(define-fun promise-persists () Bool (=> (not vote-before) (>= promise-at-vote newer)))
(define-fun acceptance-persists () Bool (=> vote-before (>= reported old)))
(push)(assert (and legal-old-vote promise-persists (not vote-before)))(check-sat)(pop)
(push)(assert (and legal-old-vote promise-persists acceptance-persists (< reported old)))(check-sat)(pop)
; Omitting the promise or accepted-state persistence permits lost intersection evidence.
(push)(assert (and legal-old-vote acceptance-persists (not vote-before) (< reported old)))(check-sat)(pop)
(push)(assert (and legal-old-vote promise-persists vote-before (< reported old)))(check-sat)(pop)
; Conditional value preservation: all already accepted ballots at or above old
; and at or below newer carry the previously chosen value (inductive hypothesis).
(declare-const highest Int)(declare-const lower Int)(declare-const selected Int)(declare-const prior-value Int)(declare-const lower-value Int)
(assert (and (>= highest reported) (<= highest newer) (<= 0 lower) (<= lower highest)))
(define-fun value-invariant () Bool (and (=> (>= highest old) (= selected prior-value)) (=> (>= lower old) (= lower-value prior-value))))
(push)(assert (and legal-old-vote promise-persists acceptance-persists value-invariant (distinct selected prior-value)))(check-sat)(pop)
(push)(assert (and legal-old-vote promise-persists acceptance-persists value-invariant (< lower old) (distinct lower-value prior-value)))(check-sat)(pop)
