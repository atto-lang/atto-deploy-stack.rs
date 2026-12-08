"""Full-width SMT model of next_ballot; not compiled Rust equivalence."""
import ctypes as C
import ctypes.util

lib = C.CDLL(ctypes.util.find_library('z3') or 'libz3.so.4')
lib.Z3_mk_config.restype = C.c_void_p
lib.Z3_mk_context.argtypes = [C.c_void_p]
lib.Z3_mk_context.restype = C.c_void_p
lib.Z3_del_config.argtypes = [C.c_void_p]
lib.Z3_del_context.argtypes = [C.c_void_p]
lib.Z3_eval_smtlib2_string.argtypes = [C.c_void_p, C.c_char_p]
lib.Z3_eval_smtlib2_string.restype = C.c_char_p
BASE = '''(set-option :timeout 15000)
(set-logic QF_BV)
(declare-const last (_ BitVec 64))
(declare-const floor (_ BitVec 64))
(declare-const p (_ BitVec 16))
(declare-const other (_ BitVec 64))
(define-fun valid () Bool (and (distinct p #x0000)
  (or (= last #x0000000000000000)
      (and (= ((_ extract 15 0) last) p) (distinct ((_ extract 63 16) last) #x000000000000)))))
(define-fun bound () (_ BitVec 64) (ite (bvugt last floor) last floor))
(define-fun rnd () (_ BitVec 48) ((_ extract 63 16) bound))
(define-fun same () (_ BitVec 64) (concat rnd p))
(define-fun reuse () Bool (and (distinct rnd #x000000000000) (bvugt same bound)))
(define-fun admitted () Bool (and valid (or reuse (distinct rnd #xffffffffffff))))
(define-fun out () (_ BitVec 64) (ite reuse same (concat (bvadd rnd #x000000000001) p)))
(define-fun eligible ((b (_ BitVec 64))) Bool
  (and (= ((_ extract 15 0) b) p) (distinct ((_ extract 63 16) b) #x000000000000)
       (bvugt b last) (bvugt b floor)))
'''
CASES = [
    ('output strictly exceeds both bounds', '(and admitted (or (bvule out last) (bvule out floor)))', 'unsat'),
    ('output preserves proposer and nonzero round', '(and admitted (not (eligible out)))', 'unsat'),
    ('minimal eligible ballot', '(and admitted (eligible other) (bvult other out))', 'unsat'),
    ('exhaustion has no eligible successor', '(and valid (not admitted) (eligible other))', 'unsat'),
    ('invalid enrollment cannot allocate', '(and (not valid) admitted)', 'unsat'),
    ('unconditional round increment mutant', '(and admitted reuse (distinct rnd #xffffffffffff) (eligible same) (bvult same (concat (bvadd rnd #x000000000001) p)))', 'sat'),
    ('wraparound mutant', '(and valid (not reuse) (= rnd #xffffffffffff) (not (eligible (concat (bvadd rnd #x000000000001) p))))', 'sat'),
    ('non-strict comparison mutant', '(and valid (distinct rnd #x000000000000) (= same bound) (not (eligible same)))', 'sat'),
]

def check(expr):
    conf = lib.Z3_mk_config()
    ctx = lib.Z3_mk_context(conf)
    lib.Z3_del_config(conf)
    try:
        return lib.Z3_eval_smtlib2_string(ctx, (BASE + '(assert ' + expr + ')\n(check-sat)\n').encode()).decode().strip()
    finally:
        lib.Z3_del_context(ctx)

if __name__ == '__main__':
    for name, query, expected in CASES:
        actual = check(query)
        print(f'{name}: {actual} (expected {expected})', flush=True)
        assert actual == expected
