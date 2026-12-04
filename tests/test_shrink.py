"""Plan shrinking: ddmin, argument minimisation and real one-minimal plans."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from consumer_sink import ConsumerSinkScenario
from simharness.faults import Fault, load_plan, save_plan
from simharness.runner import run
from simharness.shrink import ShrinkError, _Evaluator, _minimize_args, ddmin, shrink
from simharness.verify import Invariant, Violation, that
from simharness.world import Node, World

SHRINK_CASES = (
    ("commit_before_write", 64, "no_loss"),
    ("non_idempotent_write", 0, "no_duplicates"),
    ("no_fsync_sink", 15, "no_loss"),
)


def _has_violation(result_violations: Sequence[Violation], target: str) -> bool:
    return any(violation.invariant == target for violation in result_violations)


class NeverScenario:
    """A scenario that never violates anything."""

    name = "never"

    def setup(self, world: World) -> None:
        world.add_node("n", self._worker)

    async def _worker(self, node: Node) -> None:
        await node.world.loop.sleep(1_000_000)

    def invariants(self, world: World) -> list[Invariant]:
        del world
        return [that("never", lambda state: True)]

    def final_state(self, world: World) -> dict[str, Any]:
        del world
        return {}


@given(
    st.lists(st.integers(min_value=0, max_value=30), unique=True, min_size=1, max_size=10),
    st.data(),
)
@settings(max_examples=50, derandomize=True, deadline=None)
def test_ddmin_is_one_minimal_for_conjunctive_predicates(
    positions: list[int], data: st.DataObject
) -> None:
    required = set(data.draw(st.sets(st.sampled_from(positions), min_size=1)))
    events = [
        Fault(position, "clock_skew", {"node": "n", "offset_ns": 1})
        for position in positions
    ]

    def fails(plan: Sequence[Fault]) -> bool:
        return required <= {event.at_ns for event in plan}

    result = ddmin(events, fails)
    assert fails(result)
    for index in range(len(result)):
        assert not fails(result[:index] + result[index + 1 :])


@given(
    st.lists(st.integers(min_value=0, max_value=30), unique=True, min_size=1, max_size=10),
    st.data(),
)
@settings(max_examples=50, derandomize=True, deadline=None)
def test_ddmin_is_one_minimal_for_disjunctive_predicates(
    positions: list[int], data: st.DataObject
) -> None:
    allowed = set(data.draw(st.sets(st.sampled_from(positions), min_size=1)))
    events = [
        Fault(position, "clock_skew", {"node": "n", "offset_ns": 1})
        for position in positions
    ]

    def fails(plan: Sequence[Fault]) -> bool:
        return any(event.at_ns in allowed for event in plan)

    result = ddmin(events, fails)
    assert fails(result)
    for index in range(len(result)):
        assert not fails(result[:index] + result[index + 1 :])


def test_evaluator_caches_by_plan_hash_and_enforces_the_budget() -> None:
    calls: list[Sequence[Fault]] = []

    def check(plan: Sequence[Fault]) -> bool:
        calls.append(plan)
        return bool(plan)

    fault = Fault(1, "clock_skew", {"node": "n", "offset_ns": 1})
    later = Fault(2, "clock_skew", {"node": "n", "offset_ns": 1})
    evaluator = _Evaluator(check, max_runs=3)
    assert evaluator([fault]) is True
    assert evaluator([fault]) is True
    assert len(calls) == 1
    assert evaluator.runs == 1
    assert evaluator([later, fault]) is True
    assert evaluator([fault, later]) is True
    assert len(calls) == 2

    assert evaluator([]) is False
    assert evaluator([]) is False
    assert len(calls) == 3

    other = Fault(3, "clock_skew", {"node": "n", "offset_ns": 1})
    with pytest.raises(ShrinkError, match="budget"):
        evaluator([other])

    with pytest.raises(ValueError, match="max_runs"):
        _Evaluator(check, max_runs=0)


def test_ddmin_can_reduce_to_the_empty_plan() -> None:
    fault = Fault(1, "clock_skew", {"node": "n", "offset_ns": 1})
    assert ddmin([fault], lambda plan: True) == []


def test_argument_minimisation_reduces_times_counts_and_offsets() -> None:
    plan = [
        Fault(100, "stall_disk", {"node": "n", "duration_ns": 64}),
        Fault(200, "clock_skew", {"node": "n", "offset_ns": -64}),
    ]

    def fails(candidate: Sequence[Fault]) -> bool:
        duration = candidate[0].args["duration_ns"]
        offset = candidate[1].args["offset_ns"]
        return (
            isinstance(duration, int)
            and not isinstance(duration, bool)
            and duration > 0
            and isinstance(offset, int)
            and not isinstance(offset, bool)
            and offset < 0
        )

    result = _minimize_args(plan, fails)
    assert [fault.at_ns for fault in result] == [0, 0]
    assert result[0].args["duration_ns"] == 1
    assert result[1].args["offset_ns"] == -1


def test_shrink_rejects_a_plan_that_does_not_reproduce_the_target() -> None:
    with pytest.raises(ShrinkError, match="does not reproduce never"):
        shrink(NeverScenario(), 0, [], "never")
    with pytest.raises(ShrinkError, match="any invariant"):
        shrink(NeverScenario(), 0, [], None)


def test_shrink_validates_its_arguments() -> None:
    with pytest.raises(ValueError, match="max_runs"):
        shrink(NeverScenario(), 0, [], "never", max_runs=0)
    with pytest.raises(ValueError, match="target_invariant"):
        shrink(NeverScenario(), 0, [], "", max_runs=10)


def test_shrink_without_a_target_accepts_any_violation() -> None:
    scenario = ConsumerSinkScenario("non_idempotent_write")
    original = run(scenario, 0)
    minimal = shrink(scenario, 0, original.plan, None, max_runs=500)
    rerun = run(scenario, 0, plan=[fault.to_json() for fault in minimal])
    assert len(minimal) <= 4
    assert rerun.violations


@pytest.mark.parametrize(("variant", "seed", "target"), SHRINK_CASES)
def test_each_buggy_variant_shrinks_to_at_most_four_one_minimal_faults(
    variant: str,
    seed: int,
    target: str,
    tmp_path: Path,
) -> None:
    scenario = ConsumerSinkScenario(variant)
    original = run(scenario, seed)
    assert _has_violation(original.violations, target)

    minimal = shrink(scenario, seed, original.plan, target, max_runs=500)
    assert len(minimal) <= 4
    assert len(minimal) < len(original.plan)

    rerun = run(scenario, seed, plan=[fault.to_json() for fault in minimal])
    assert _has_violation(rerun.violations, target)

    for index in range(len(minimal)):
        candidate = minimal[:index] + minimal[index + 1 :]
        result = run(scenario, seed, plan=[fault.to_json() for fault in candidate])
        assert not _has_violation(result.violations, target), (
            f"removing fault {index} from {minimal!r} kept {target}"
        )

    path = tmp_path / "plan.min.json"
    save_plan(path, minimal)
    assert load_plan(path) == minimal
