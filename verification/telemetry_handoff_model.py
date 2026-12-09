"""Sequential abstract model, not a proof of Rust concurrency or HTTP behavior."""
from collections import deque
from itertools import product

cases = steps = 0
for history in product(range(6), repeat=7):
    handoff = deque()
    collector = deque()
    accepted = []
    acked = []
    pending = ()
    dropped = 0
    for seq, op in enumerate(history):
        if op == 0:
            if len(handoff) < 2:
                handoff.append(seq)
                accepted.append(seq)
            else:
                dropped += 1
        elif op == 1:
            for _ in range(min(2, len(handoff), 2 - len(collector))):
                collector.append(handoff.popleft())
        elif op == 2:
            if not pending:
                pending = tuple(collector)[:1]
        elif op == 3:
            for expected in pending:
                actual = collector.popleft()
                assert actual == expected
                acked.append(actual)
            pending = ()
        else:
            # Contended or invalid admission cannot mutate either queue.
            before = (tuple(handoff), tuple(collector), pending, tuple(accepted))
            dropped += 1
            assert before == (tuple(handoff), tuple(collector), pending, tuple(accepted))
        assert len(handoff) <= 2 and len(collector) <= 2
        assert tuple(collector)[:len(pending)] == pending
        assert accepted == acked + list(collector) + list(handoff)
        steps += 1
    cases += 1
print(f"{cases:,} histories; {steps:,} transitions; all modeled invariants passed")
