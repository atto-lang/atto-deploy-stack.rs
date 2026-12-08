#!/usr/bin/env python3
"""Finite response classification model; not Rust/HTTP refinement evidence."""
from itertools import product


def definitive(status, valid, retryable, mutant=None):
    if mutant == "malformed_terminal":
        valid = True
    if mutant == "ignore_retryable":
        retryable = False
    uncertain = (408, 429) if mutant != "ignore_transient" else ()
    return 400 <= status < 500 and valid and not retryable and status not in uncertain


def oracle(status, valid, retryable):
    return valid and retryable is False and status in (set(range(400, 500)) - {408, 429})


cases = list(product(range(300, 600), (False, True), (False, True)))
for case in cases:
    if definitive(*case) != oracle(*case):
        raise SystemExit(f"policy mismatch: {case}")
for mutant in ("malformed_terminal", "ignore_retryable", "ignore_transient"):
    if not any(definitive(*case, mutant=mutant) != oracle(*case) for case in cases):
        raise SystemExit(f"undetected mutant: {mutant}")
print(f"{len(cases)} finite response cases; 3/3 policy mutants detected")
