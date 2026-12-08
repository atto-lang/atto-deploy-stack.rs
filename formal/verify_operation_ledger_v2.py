#!/usr/bin/env python3
"""Exhaustive finite-state model for the Atto v2 operation-ledger contract.

This verifies the abstract policy model only. It does not prove SQLite,
Rust implementation correctness, runtime-side deduplication, or backend parity.
"""
from __future__ import annotations

from dataclasses import dataclass
from itertools import permutations, product

STATUSES = ("pending", "accepted", "running", "converged", "failed")
TERMINAL = frozenset(("converged", "failed"))
LEGAL = frozenset(
    {
        ("pending", "accepted"),
        ("pending", "failed"),
        ("accepted", "running"),
        ("accepted", "converged"),
        ("accepted", "failed"),
        ("running", "converged"),
        ("running", "failed"),
    }
)


class Conflict(Exception):
    pass


@dataclass(frozen=True)
class Command:
    kind: int
    target: int
    process_generation: int
    payload: int

    def fingerprint_tuple(self) -> tuple[int, int, int, int]:
        # This is the canonical tuple abstraction covered by the API request hash.
        return (self.kind, self.target, self.process_generation, self.payload)


@dataclass(frozen=True)
class Operation:
    operation_id: int
    command: Command
    status: str = "pending"
    runtime_receipt: int | None = None


def transition(current: str, next_status: str) -> str:
    if current not in STATUSES or next_status not in STATUSES:
        raise Conflict("unknown status")
    if (current, next_status) not in LEGAL:
        raise Conflict(f"illegal transition {current}->{next_status}")
    return next_status


def apply_outcome(operation: Operation, outcome: str, receipt: int | None = None) -> Operation:
    """Model runtime outcomes and late duplicate responses."""
    if outcome == "unknown":
        # A timeout/5xx is not evidence of rejection or non-execution.
        return operation

    if outcome == "accepted":
        if operation.status == "pending":
            if receipt is None or receipt <= 0:
                raise Conflict("invalid runtime receipt")
            return Operation(operation.operation_id, operation.command, "accepted", receipt)
        if operation.runtime_receipt == receipt and receipt is not None:
            return operation
        raise Conflict("contradictory runtime acceptance")

    if outcome == "rejected":
        if operation.status == "pending":
            return Operation(operation.operation_id, operation.command, "failed", None)
        if operation.status == "failed":
            return operation
        raise Conflict("late rejection contradicts accepted operation")

    raise ValueError(outcome)


def generation_admits(expected: int, actual: int) -> bool:
    return expected > 0 and actual > 0 and expected == actual


def admit(existing: dict[str, Operation], key: str, command: Command) -> tuple[Operation, bool]:
    prior = existing.get(key)
    if prior is not None:
        if prior.command.fingerprint_tuple() != command.fingerprint_tuple():
            raise Conflict("idempotency key reused for a different command")
        return prior, True

    operation = Operation(len(existing) + 1, command)
    existing[key] = operation
    return operation, False


def check_transition_graph() -> int:
    checked = 0
    for current, next_status in product(STATUSES, repeat=2):
        allowed = (current, next_status) in LEGAL
        if allowed:
            assert transition(current, next_status) == next_status
        else:
            try:
                transition(current, next_status)
            except Conflict:
                pass
            else:
                raise AssertionError(f"illegal edge admitted: {current}->{next_status}")
        checked += 1

    for terminal in TERMINAL:
        for next_status in STATUSES:
            assert (terminal, next_status) not in LEGAL
            try:
                transition(terminal, next_status)
            except Conflict:
                pass
            else:
                raise AssertionError("terminal state reopened")
            checked += 1
    return checked


def check_late_response_ordering() -> int:
    checked = 0
    commands = [Command(0, 0, 1, 0)]
    for command in commands:
        pending = Operation(1, command)
        accepted = apply_outcome(pending, "accepted", receipt=7)
        assert accepted.status == "accepted"
        assert apply_outcome(accepted, "unknown") == accepted
        try:
            apply_outcome(accepted, "rejected")
        except Conflict:
            pass
        else:
            raise AssertionError("late rejection regressed accepted operation")
        assert apply_outcome(pending, "unknown") == pending

        failed = apply_outcome(pending, "rejected")
        assert failed.status == "failed"
        assert apply_outcome(failed, "rejected") == failed
        assert apply_outcome(failed, "unknown") == failed
        try:
            apply_outcome(failed, "accepted", receipt=8)
        except Conflict:
            pass
        else:
            raise AssertionError("failed operation accepted a later receipt")
        checked += 8
    return checked


def check_generation_fencing() -> int:
    checked = 0
    for expected, actual in product(range(0, 4), repeat=2):
        allowed = generation_admits(expected, actual)
        assert allowed == (expected > 0 and actual > 0 and expected == actual)
        if expected != actual or expected == 0 or actual == 0:
            assert not allowed
        checked += 1
    return checked


def check_idempotency_binding() -> int:
    commands = list(product(range(2), repeat=4))
    checked = 0
    for left, right in product(commands, repeat=2):
        store: dict[str, Operation] = {}
        first = Command(*left)
        second = Command(*right)
        original, duplicate = admit(store, "same-key", first)
        assert not duplicate
        if first.fingerprint_tuple() == second.fingerprint_tuple():
            repeated, duplicate = admit(store, "same-key", second)
            assert duplicate and repeated.operation_id == original.operation_id
        else:
            try:
                admit(store, "same-key", second)
            except Conflict:
                pass
            else:
                raise AssertionError("idempotency collision admitted")
        checked += 1
    return checked


def check_serialized_concurrent_admission() -> int:
    commands = [
        Command(0, 0, 1, 1),
        Command(0, 0, 1, 1),
        Command(0, 1, 1, 1),
    ]
    checked = 0
    # Every serialized arrival order has exactly one creator for the shared key.
    for order in permutations(commands):
        store: dict[str, Operation] = {}
        outcomes = []
        for command in order:
            try:
                outcomes.append(admit(store, "shared-key", command))
            except Conflict:
                outcomes.append(None)
        creators = [item for item in outcomes if item is not None and not item[1]]
        assert len(creators) == 1
        assert len(store) == 1
        for item in outcomes:
            if item is not None:
                assert item[0].operation_id == creators[0][0].operation_id
        checked += 1
    return checked


def main() -> None:
    checks = {
        "transition_graph_and_terminal_states": check_transition_graph(),
        "late_response_ordering": check_late_response_ordering(),
        "process_generation_fencing": check_generation_fencing(),
        "idempotency_key_binding": check_idempotency_binding(),
        "serialized_concurrent_admission": check_serialized_concurrent_admission(),
    }
    for name, count in checks.items():
        print(f"FORMAL_MODEL|{name}|PASS|cases={count}")
    print(f"FORMAL_MODEL|TOTAL|PASS|cases={sum(checks.values())}")


if __name__ == "__main__":
    main()
