"""ddmin-based fault-plan shrinker.

``shrink`` reruns ``(seed, plan)`` and caches by canonical plan hash. It removes
chunks of events with ddmin, moves timestamps and numeric arguments toward their
minimum while the target invariant still fails, then performs a final removal pass
so the returned plan is 1-minimal.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from typing import Any

from simharness.faults import Fault, normalize_plan, plan_hash
from simharness.runner import DEFAULT_DURATION_NS, DEFAULT_MAX_EVENTS, Scenario, run

FailureCheck = Callable[[Sequence[Fault]], bool]

_REDUCIBLE_ARGS: dict[str, tuple[str, ...]] = {
    "partition": ("duration_ns",),
    "drop_messages": ("count",),
    "delay_messages": ("extra_ns", "count"),
    "duplicate_messages": ("count",),
    "stall_disk": ("duration_ns",),
    "fail_write": ("count",),
    "clock_skew": ("offset_ns",),
}


class ShrinkError(RuntimeError):
    """A plan could not be shrunk, or the rerun budget was exhausted."""


class _Evaluator:
    """Memoise failure checks by plan hash and enforce a rerun budget."""

    def __init__(self, check: FailureCheck, max_runs: int) -> None:
        if isinstance(max_runs, bool) or not isinstance(max_runs, int) or max_runs <= 0:
            raise ValueError("max_runs must be a positive int")
        self._check = check
        self._cache: dict[str, bool] = {}
        self.max_runs = max_runs
        self.runs = 0

    def __call__(self, plan: Sequence[Fault]) -> bool:
        ordered = normalize_plan(plan)
        key = plan_hash(ordered)
        if key in self._cache:
            return self._cache[key]
        if self.runs >= self.max_runs:
            raise ShrinkError(f"shrink budget exhausted after {self.runs} reruns")
        outcome = self._check(ordered)
        self._cache[key] = outcome
        self.runs += 1
        return outcome


def _partition(size: int, parts: int) -> list[list[int]]:
    chunk, extra = divmod(size, parts)
    partitions: list[list[int]] = []
    start = 0
    for index in range(parts):
        width = chunk + (1 if index < extra else 0)
        partitions.append(list(range(start, start + width)))
        start += width
    return partitions


def ddmin(plan: Sequence[Fault], fails: FailureCheck) -> list[Fault]:
    """Return a 1-minimal subset of ``plan`` for which ``fails`` remains true."""
    current = normalize_plan(plan)
    if current and fails([]):
        return []
    parts = 2
    while len(current) >= 2:
        reduced = False
        for indices in _partition(len(current), parts):
            removed = set(indices)
            candidate = [
                fault for index, fault in enumerate(current) if index not in removed
            ]
            if fails(candidate):
                current = candidate
                parts = max(parts - 1, 2)
                reduced = True
                break
        if reduced:
            continue
        if parts >= len(current):
            break
        parts = min(parts * 2, len(current))
    return current


def _toward_zero(value: int) -> list[int]:
    candidates: list[int] = []
    current = value
    while current != 0:
        current = current // 2 if current > 0 else -((-current) // 2)
        candidates.append(current)
    return candidates


def _replace_at(plan: Sequence[Fault], index: int, at_ns: int) -> list[Fault]:
    return [
        replace(fault, at_ns=at_ns) if position == index else fault
        for position, fault in enumerate(plan)
    ]


def _replace_arg(plan: Sequence[Fault], index: int, name: str, value: int) -> list[Fault]:
    def updated(fault: Fault) -> Fault:
        args = dict(fault.args)
        args[name] = value
        return replace(fault, args=args)

    return [
        updated(fault) if position == index else fault
        for position, fault in enumerate(plan)
    ]


def _minimize_args(plan: Sequence[Fault], fails: FailureCheck) -> list[Fault]:
    current = list(plan)
    for index in range(len(current)):
        for candidate in _toward_zero(current[index].at_ns):
            trial = _replace_at(current, index, candidate)
            if not fails(trial):
                break
            current = trial
        for name in _REDUCIBLE_ARGS.get(current[index].kind, ()):
            value = current[index].args.get(name)
            if isinstance(value, bool) or not isinstance(value, int):
                continue
            for candidate in _toward_zero(value):
                trial = _replace_arg(current, index, name, candidate)
                if not fails(trial):
                    break
                current = trial
    return current


def _one_minimal(plan: Sequence[Fault], fails: FailureCheck) -> list[Fault]:
    current = list(plan)
    changed = True
    while changed:
        changed = False
        for index in range(len(current)):
            candidate = current[:index] + current[index + 1 :]
            if fails(candidate):
                current = candidate
                changed = True
                break
    return current


def shrink(
    scenario: Scenario,
    seed: int,
    plan: Sequence[Fault | Mapping[str, Any]],
    target_invariant: str | None = None,
    *,
    max_runs: int = 500,
    duration_ns: int = DEFAULT_DURATION_NS,
    max_events: int = DEFAULT_MAX_EVENTS,
) -> list[Fault]:
    """Shrink ``plan`` while ``target_invariant`` still fails on the same seed.

    ``target_invariant=None`` accepts any violation. The result is 1-minimal:
    removing any one event makes the target disappear. Raises ``ShrinkError`` if
    the input plan does not reproduce the target or the rerun budget runs out.
    """
    if isinstance(max_runs, bool) or not isinstance(max_runs, int) or max_runs <= 0:
        raise ValueError("max_runs must be a positive int")
    if target_invariant is not None and (
        not isinstance(target_invariant, str) or not target_invariant
    ):
        raise ValueError("target_invariant must be a non-empty str or None")

    initial = normalize_plan(plan)

    def check(candidate: Sequence[Fault]) -> bool:
        result = run(
            scenario,
            seed,
            plan=[fault.to_json() for fault in candidate],
            duration_ns=duration_ns,
            max_events=max_events,
        )
        if target_invariant is None:
            return bool(result.violations)
        return any(
            violation.invariant == target_invariant for violation in result.violations
        )

    evaluator = _Evaluator(check, max_runs=max_runs)
    if not evaluator(initial):
        target = target_invariant or "any invariant"
        raise ShrinkError(f"plan does not reproduce {target} for seed {seed}")

    reduced = ddmin(initial, evaluator)
    reduced = _minimize_args(reduced, evaluator)
    reduced = _one_minimal(reduced, evaluator)
    return normalize_plan(reduced)
