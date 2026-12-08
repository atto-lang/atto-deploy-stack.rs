"""Fail-closed execution of committed arithmetic proof and mutation queries."""
import ctypes as C
from ctypes.util import find_library
from pathlib import Path

MODELS = {
    'DesiredCapacityAudit.smt2': ['unsat'] * 8 + ['sat'] * 2,
    'RuntimeReceiptReplay.smt2': ['unsat'] * 7 + ['sat'] * 3,
    'ReservationIntent.smt2': ['unsat'] * 7 + ['sat'] * 3,
    'ReceiptRequiredTransitions.smt2': ['unsat'] * 6 + ['sat'] * 3,
    'ReceiptBoundProgress.smt2': ['unsat'] * 8 + ['sat'] * 5,
    'RuntimeDedup.smt2': ['unsat'] * 8 + ['sat'] * 3,
    'SlotReconcile.smt2': ['unsat'] * 7 + ['sat'] * 3,
    'RetirementWatermark.smt2': ['unsat'] * 8 + ['sat'] * 3,
    'MultiSlotCapacity.smt2': ['unsat'] * 8 + ['sat'] * 4,
    'MultiProvider.smt2': ['unsat'] * 9 + ['sat'] * 4,
    'ProducerRetention.smt2': ['unsat'] * 9 + ['sat'] * 4,
    'MembershipFence.smt2': ['unsat'] * 8 + ['sat'] * 3,
    'QuorumWidth.smt2': ['unsat'] * 7 + ['sat'] * 2,
    'BallotAllocation.smt2': ['unsat'] * 8 + ['sat'] * 3,
    'PhaseOne.smt2': ['unsat','sat','unsat','unsat','sat','sat','unsat','sat'],
    'SignedDecision.smt2': ['unsat'] * 8 + ['sat'] * 4,
    'DecisionRecovery.smt2': ['unsat'] * 8 + ['sat'] * 4,
    'DecisionMarker.smt2': ['unsat'] * 8 + ['sat'] * 3,
}


def main():
    name = find_library('z3')
    if not name:
        raise RuntimeError('native Z3 library unavailable')
    z = C.CDLL(name)
    z.Z3_mk_config.restype = C.c_void_p
    z.Z3_mk_context.argtypes = [C.c_void_p]
    z.Z3_mk_context.restype = C.c_void_p
    z.Z3_del_config.argtypes = [C.c_void_p]
    z.Z3_del_context.argtypes = [C.c_void_p]
    z.Z3_eval_smtlib2_string.argtypes = [C.c_void_p, C.c_char_p]
    z.Z3_eval_smtlib2_string.restype = C.c_char_p
    z.Z3_get_full_version.restype = C.c_char_p
    print('Z3', z.Z3_get_full_version().decode())
    for filename, expected in MODELS.items():
        source = Path(__file__).resolve().with_name(filename).read_bytes()
        config = z.Z3_mk_config()
        if not config:
            raise RuntimeError('Z3 config allocation failed')
        context = z.Z3_mk_context(config)
        z.Z3_del_config(config)
        if not context:
            raise RuntimeError('Z3 context allocation failed')
        try:
            output = z.Z3_eval_smtlib2_string(context, source)
            if output is None:
                raise RuntimeError(f'{filename}: missing Z3 output')
            actual = output.decode().split()
            if actual != expected:
                raise RuntimeError(f'{filename}: expected {expected}; got {actual}')
        finally:
            z.Z3_del_context(context)
        print(f'{filename}: {actual.count("unsat")} UNSAT, {actual.count("sat")} SAT')


if __name__ == '__main__':
    main()
