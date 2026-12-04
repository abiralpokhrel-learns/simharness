"""Runner, invariants and replay tests."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import pytest

from simharness.guards import NondeterminismError
from simharness.runner import RunResult, _execute, run, run_many
from simharness.trace import (
    DivergenceError,
    Event,
    canonical_json,
    events_from_jsonl,
    load_trace_jsonl,
    replay,
)
from simharness.verify import Invariant, Violation, that
from simharness.world import Node, World


class ToyScenario:
    name = "toy"

    def setup(self, world: World) -> None:
        async def worker(node: Node) -> None:
            node.volatile["value"] = 1
            await node.disk.write("/k", b"v")
            await node.disk.fsync("/k")
            await world.loop.sleep(5)
            world.log("done", value=node.volatile["value"])

        world.add_node("n", worker)

    def invariants(self, world: World) -> list[Invariant]:
        def always(state: dict[str, Any]) -> bool:
            return True

        return [that("always", always)]

    def final_state(self, world: World) -> dict[str, Any]:
        return {"now": world.now_ns, "node": "n"}


class BadInvariantScenario(ToyScenario):
    def invariants(self, world: World) -> list[Invariant]:
        def bad(state: dict[str, Any]) -> list[Violation]:
            return [Violation("bad", "expected failure", {"state": "x"})]

        return [that("bad", bad)]


class CrashScenario:
    name = "crash"

    def setup(self, world: World) -> None:
        async def worker(node: Node) -> None:
            raise ValueError("kaboom")

        world.add_node("n", worker)

    def invariants(self, world: World) -> list[Invariant]:
        return []

    def final_state(self, world: World) -> dict[str, Any]:
        return {}


class TimeScenario:
    name = "time"

    def setup(self, world: World) -> None:
        time.time()

    def invariants(self, world: World) -> list[Invariant]:
        return []

    def final_state(self, world: World) -> dict[str, Any]:
        return {}


def test_run_is_deterministic_and_verifies() -> None:
    first = run(ToyScenario(), 42, plan=[])
    second = run(ToyScenario(), 42, plan=[])

    assert first == second
    assert first.stop_reason == "idle"
    assert first.events > 0
    assert len(first.trace_hash) == 64
    assert len(first.final_state_hash) == 64
    assert first.plan == []
    assert first.violations == []


def test_custom_invariant_violations_are_reported() -> None:
    result = run(BadInvariantScenario(), 0, plan=[])
    assert [violation.invariant for violation in result.violations] == ["bad"]
    assert result.violations[0].message == "expected failure"
    assert result.violations[0].evidence == {"state": "x"}


def test_task_crash_becomes_a_violation() -> None:
    result = run(CrashScenario(), 0, plan=[])
    assert [violation.invariant for violation in result.violations] == ["task_crashed"]
    assert "kaboom" in result.violations[0].message


def test_run_many_yields_sorted_seeds() -> None:
    results = list(run_many(ToyScenario(), [3, 1, 2], plan=[]))
    assert [result.seed for result in results] == [1, 2, 3]


def test_run_result_json_roundtrip_preserves_violations() -> None:
    result = run(BadInvariantScenario(), 0, plan=[])
    restored = RunResult.from_json(result.to_json())
    assert restored == result
    assert restored.violations[0].evidence == {"state": "x"}


def test_run_result_json_rejects_invalid_shapes() -> None:
    payload: dict[str, Any] = {
        "seed": 0,
        "plan": [],
        "trace_hash": "a" * 64,
        "events": 0,
        "stop_reason": "idle",
        "violations": [],
        "final_state_hash": "b" * 64,
    }
    with pytest.raises(ValueError, match="JSON object"):
        RunResult.from_json([])
    bad_seed = dict(payload)
    bad_seed["seed"] = True
    with pytest.raises(ValueError, match="seed"):
        RunResult.from_json(bad_seed)
    bad_plan = dict(payload)
    bad_plan["plan"] = "nope"
    with pytest.raises(ValueError, match="plan"):
        RunResult.from_json(bad_plan)
    bad_violation = dict(payload)
    bad_violation["violations"] = [{"invariant": "", "message": "x", "evidence": {}}]
    with pytest.raises(ValueError, match="invariant"):
        RunResult.from_json(bad_violation)


def test_run_generates_a_plan_when_none_is_given() -> None:
    first = run(ToyScenario(), 42)
    second = run(ToyScenario(), 42)
    assert first.plan
    assert first.plan == second.plan
    assert first.trace_hash == second.trace_hash


def test_run_uses_an_explicit_plan_exactly() -> None:
    plan = [{"at_ns": 5, "kind": "clock_skew", "args": {"node": "n", "offset_ns": 7}}]
    result = run(ToyScenario(), 42, plan=plan)
    assert result.plan == plan
    assert len(result.trace_hash) == 64


def test_run_requires_hash_seed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PYTHONHASHSEED", "1")
    with pytest.raises(RuntimeError, match="PYTHONHASHSEED"):
        run(ToyScenario(), 0)


def test_guards_are_active_during_setup() -> None:
    with pytest.raises(NondeterminismError) as info:
        run(TimeScenario(), 0)
    assert info.value.name == "time.time"


def test_replay_matches_hash_and_events() -> None:
    world, result = _execute(ToyScenario(), 42)
    replayed = replay(
        ToyScenario(),
        42,
        expect_hash=result.trace_hash,
        expect_trace=world.trace.events,
    )
    assert replayed.trace_hash == result.trace_hash


def test_replay_reports_the_first_mutated_event() -> None:
    world, _result = _execute(ToyScenario(), 42)
    events = list(world.trace.events)
    index = 3
    original = events[index]
    mutated = Event(
        seq=original.seq,
        t_ns=original.t_ns,
        kind=original.kind,
        node=original.node,
        detail={**original.detail, "mutated": True},
    )
    events[index] = mutated

    with pytest.raises(DivergenceError) as info:
        replay(ToyScenario(), 42, expect_trace=events)
    assert info.value.index == index
    assert info.value.expected == mutated
    assert info.value.actual == original


def test_replay_hash_only_divergence() -> None:
    _, result = _execute(ToyScenario(), 42)
    wrong = "0" * 64
    with pytest.raises(DivergenceError) as info:
        replay(ToyScenario(), 42, expect_hash=wrong)
    assert info.value.expected_hash == wrong
    assert info.value.actual_hash == result.trace_hash


def test_saved_trace_roundtrip_and_validation(tmp_path: Path) -> None:
    world, _ = _execute(ToyScenario(), 42)
    text = world.trace.to_jsonl()
    events = events_from_jsonl(text)
    assert events == list(world.trace.events)

    path = tmp_path / "trace.jsonl"
    path.write_text(text, encoding="utf-8")
    assert load_trace_jsonl(path) == events

    lines = text.splitlines()
    record = json.loads(lines[2])
    record["hash"] = "0" * 64
    lines[2] = canonical_json(record)
    with pytest.raises(ValueError, match="hash chain mismatch"):
        events_from_jsonl("\n".join(lines))


def test_replay_from_saved_trace_file(tmp_path: Path) -> None:
    world, result = _execute(ToyScenario(), 7)
    path = tmp_path / "trace.jsonl"
    path.write_text(world.trace.to_jsonl(), encoding="utf-8")

    replay(
        ToyScenario(),
        7,
        expect_hash=result.trace_hash,
        expect_trace=load_trace_jsonl(path),
    )
