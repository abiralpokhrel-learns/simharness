"""Section 6 acceptance: 1000 seeds per variant and exact reruns of every failure.

Runs are independent, so they are spread across a spawn-based process pool. Each
worker gets only a seed and an optional saved plan; the result compared here contains
the trace hash, violations, final-state hash, stop reason and event count.
"""

from __future__ import annotations

import multiprocessing
import os
from collections.abc import Callable, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from typing import Any, TypeVar

import pytest

from consumer_sink import ConsumerSinkScenario
from simharness.runner import RunResult, run
from simharness.trace import canonical_json

SEEDS = range(1000)
BUGGY_VARIANTS = {
    "commit_before_write": "no_loss",
    "non_idempotent_write": "no_duplicates",
    "no_fsync_sink": "no_loss",
}
MAX_JOBS = 16
RERUNS_PER_FAILURE = 10

_T = TypeVar("_T")
_R = TypeVar("_R")


@dataclass(frozen=True)
class _Case:
    variant: str
    seed: int
    plan: list[dict[str, Any]] | None = None


@dataclass(frozen=True)
class _CaseResult:
    variant: str
    seed: int
    plan: list[dict[str, Any]]
    trace_hash: str
    final_state_hash: str
    stop_reason: str
    events: int
    violations: tuple[tuple[str, str, str], ...]


@dataclass(frozen=True)
class _Check:
    case: _Case
    expected: _CaseResult


def _run_case(case: _Case) -> _CaseResult:
    result = run(ConsumerSinkScenario(case.variant), case.seed, plan=case.plan)
    return _summarise(case.variant, result)


def _summarise(variant: str, result: RunResult) -> _CaseResult:
    return _CaseResult(
        variant=variant,
        seed=result.seed,
        plan=result.plan,
        trace_hash=result.trace_hash,
        final_state_hash=result.final_state_hash,
        stop_reason=result.stop_reason,
        events=result.events,
        violations=tuple(
            (violation.invariant, violation.message, canonical_json(violation.evidence))
            for violation in result.violations
        ),
    )


def _check_case(check: _Check) -> _CaseResult | None:
    actual = _run_case(check.case)
    return None if actual == check.expected else actual


def _worker_count() -> int:
    return max(1, min(MAX_JOBS, os.cpu_count() or 1))


def _map_cases(
    function: Callable[[_T], _R],
    cases: Sequence[_T],
    *,
    chunksize: int = 8,
) -> list[_R]:
    jobs = _worker_count()
    if jobs == 1:
        return [function(case) for case in cases]
    context = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(max_workers=jobs, mp_context=context) as pool:
        return list(pool.map(function, cases, chunksize=chunksize))


def _scan(variant: str) -> list[_CaseResult]:
    cases = [_Case(variant, seed) for seed in SEEDS]
    return _map_cases(_run_case, cases)


def test_correct_variant_has_zero_violations_over_1000_seeds() -> None:
    for result in _scan("correct"):
        assert result.violations == (), f"seed {result.seed}: {result.violations}"
        assert result.stop_reason == "idle", f"seed {result.seed}: {result.stop_reason}"


@pytest.mark.parametrize(("variant", "required"), BUGGY_VARIANTS.items())
def test_buggy_variant_is_flagged_and_failures_reproduce(variant: str, required: str) -> None:
    failures = [result for result in _scan(variant) if result.violations]
    assert len(failures) >= 5, f"{variant} was only flagged on {len(failures)} seeds"

    flagged = {violation[0] for result in failures for violation in result.violations}
    assert required in flagged

    checks = [
        _Check(_Case(variant, failed.seed, plan=failed.plan), failed)
        for failed in failures
        for _ in range(RERUNS_PER_FAILURE)
    ]
    mismatches = [result for result in _map_cases(_check_case, checks) if result is not None]
    assert mismatches == [], f"{variant} diverged on seeds {sorted({m.seed for m in mismatches})}"
