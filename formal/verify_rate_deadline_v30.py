"""SMT arithmetic lemmas for ordered expiry; not a Rust equivalence proof."""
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

# Euclidean division: d = q*r + rem, 0 <= rem < r.
# Products use mathematical integers. The deadline is q + (rem != 0).
BASE = '''(set-option :timeout 10000)
(set-logic QF_NIA)
(declare-const d Int)
(declare-const r Int)
(declare-const q Int)
(declare-const rem Int)
(declare-const e Int)
(assert (and (<= 0 d) (<= d 1000000000000000000)
             (<= 1 r) (<= r 1000000000)
             (<= 0 q) (<= 0 rem) (< rem r)
             (= d (+ (* q r) rem))))
(define-fun n () Int (+ q (ite (= rem 0) 0 1)))
'''
CASES = [
    ('deadline fits u64', '(or (< n 0) (> n 18446744073709551615))', 'unsat'),
    ('full at deadline', '(< (* n r) d)', 'unsat'),
    ('not full before deadline', '(and (<= 0 e) (< e n) (>= (* e r) d))', 'unsat'),
    ('full after deadline', '(and (>= e n) (< (* e r) d))', 'unsat'),
    ('floor mutant premature', '(and (> rem 0) (< (* q r) d))', 'sat'),
    ('ceil plus one mutant late', '(and (= e n) (< e (+ n 1)) (>= (* e r) d))', 'sat'),
]

def check(extra):
    conf = lib.Z3_mk_config()
    ctx = lib.Z3_mk_context(conf)
    lib.Z3_del_config(conf)
    try:
        return lib.Z3_eval_smtlib2_string(ctx, (BASE + '(assert ' + extra + ')\n(check-sat)\n').encode()).decode().strip()
    finally:
        lib.Z3_del_context(ctx)

if __name__ == '__main__':
    for name, query, expected in CASES:
        actual = check(query)
        print(f'{name}: {actual} (expected {expected})', flush=True)
        assert actual == expected
