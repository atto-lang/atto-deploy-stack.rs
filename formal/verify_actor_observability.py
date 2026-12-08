"""Independent finite-domain model for observability admission.

Not a proof that the Rust implementation refines this model. The arithmetic
argument extends to u64; compiled Rust and HTTP integration require separate CI.
"""
from itertools import product


def valid_counts(t, r, s):
    return r <= t and s <= t - r


def pressure(depth, cap):
    if cap is None or cap == 0 or depth > cap:
        return "unknown"
    if depth == cap:
        return "full"
    return "high" if 5 * depth >= 4 * cap else "normal"


def admit_chunk(current, incoming, limit):
    return current <= limit and incoming <= limit - current


def main():
    n = 0
    for t, r, s in product(range(256), repeat=3):
        assert valid_counts(t, r, s) == (r + s <= t)
        n += 1
    print("state-count cases:", n)
    maximum = (1 << 64) - 1
    assert min(maximum, maximum + 1) <= maximum
    assert not valid_counts(maximum, maximum, 1)
    for cap, depth in product(range(256), range(257)):
        expected = (
            "unknown" if cap == 0 or depth > cap else
            "full" if depth == cap else
            "high" if depth >= (4 * cap + 4) // 5 else "normal"
        )
        assert pressure(depth, cap) == expected
    assert pressure(0, None) == "unknown"
    print("pressure cases:", 256 * 257)
    n = accepted = 0
    for r0, p0, r1, p1, same, t0, t1 in product(
        range(8), range(8), range(8), range(8), range(2), range(4), range(4)
    ):
        admit = (
            same and p0 <= r0 and p1 <= r1 and max(r0, p0, r1, p1) < 7
            and t1 > t0 and r1 >= r0 and p1 >= p0
        )
        if admit:
            assert p1 - p0 <= (r0 - p0) + (r1 - r0)
            accepted += 1
        n += 1
    print("delta cases:", n, "accepted:", accepted)
    n = 0
    for current, incoming, limit in product(range(65), repeat=3):
        assert admit_chunk(current, incoming, limit) == (
            current + incoming <= limit
        )
        n += 1
    assert not admit_chunk(maximum, 1, maximum)
    assert admit_chunk(maximum - 1, 1, maximum)
    print("response admission cases:", n)


if __name__ == "__main__":
    main()
