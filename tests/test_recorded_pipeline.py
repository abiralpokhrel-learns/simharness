"""Record -> tape -> replay: fidelity, determinism and fault exposure."""

from __future__ import annotations

from pathlib import Path

from consumer_sink.model import PARTITIONS, make_source_rows
from simharness.runner import RunResult, _execute, run
from simharness.shrink import shrink
from simharness.tape import Tape, TapeWriter
from simharness.taped import TapeScenario
from taped_consumer.live import record_demo
from taped_consumer.program import (
    PROGRAM_REF,
    PROJECTOR_REF,
    TapedConsumer,
    TapedConsumerProjector,
    encode_batch,
)

ROWS = 60
BATCH_SIZE = 10
DELIVERY_SPACING_NS = 1_000_000


def make_tape(tmp_path: Path) -> Tape:
    path = tmp_path / "tape.jsonl"
    source = make_source_rows(ROWS, PARTITIONS)
    writer = TapeWriter(
        path,
        program=PROGRAM_REF,
        projector=PROJECTOR_REF,
        meta={"rows": ROWS, "batch_size": BATCH_SIZE},
    )
    for index, start in enumerate(range(0, len(source), BATCH_SIZE)):
        writer.append(
            index * DELIVERY_SPACING_NS,
            encode_batch(source[start : start + BATCH_SIZE]),
        )
    writer.close()
    return Tape.load(path)


def replay(
    tape: Tape, bug: str, plan: list[dict[str, object]] | None = None
) -> RunResult:
    scenario = TapeScenario(tape, TapedConsumer(bug), TapedConsumerProjector())
    return run(scenario, 0, plan=[] if plan is None else plan)


def test_tape_replay_reconstructs_state_and_is_deterministic(tmp_path: Path) -> None:
    tape = make_tape(tmp_path)
    scenario = TapeScenario(tape, TapedConsumer("correct"), TapedConsumerProjector())
    world, first = _execute(scenario, 0, [])
    state = scenario.final_state(world)
    assert first.violations == []
    assert first.stop_reason == "idle"
    assert len(state["source"]) == ROWS
    assert len(state["sink"]) == ROWS
    assert len(state["commits"]) == (ROWS // BATCH_SIZE) * PARTITIONS

    second = replay(tape, "correct")
    assert second.trace_hash == first.trace_hash

    third = replay(tape, "correct")
    assert third.trace_hash == first.trace_hash


def test_duplicate_delivery_breaks_only_the_non_idempotent_variant(tmp_path: Path) -> None:
    tape = make_tape(tmp_path)
    plan = [
        {
            "at_ns": 0,
            "kind": "duplicate_messages",
            "args": {"src": "broker", "dst": "consumer", "count": 2},
        }
    ]
    assert replay(tape, "correct", plan).violations == []
    violations = replay(tape, "non_idempotent_write", plan).violations
    assert "no_duplicates" in {violation.invariant for violation in violations}


def test_crash_between_commit_and_write_breaks_commit_before_write(tmp_path: Path) -> None:
    tape = make_tape(tmp_path)
    plan = [
        {
            "at_ns": 0,
            "kind": "stall_disk",
            "args": {"node": "consumer", "duration_ns": 10_000_000},
        },
        {"at_ns": 5_000_000, "kind": "kill_node", "args": {"node": "consumer"}},
        {"at_ns": 6_000_000, "kind": "restart_node", "args": {"node": "consumer"}},
    ]
    assert replay(tape, "correct", plan).violations == []
    violations = replay(tape, "commit_before_write", plan).violations
    assert "no_loss" in {violation.invariant for violation in violations}


def test_crash_after_commit_breaks_no_fsync_sink(tmp_path: Path) -> None:
    tape = make_tape(tmp_path)
    plan = [{"at_ns": 10_000_000, "kind": "kill_node", "args": {"node": "consumer"}}]
    assert replay(tape, "correct", plan).violations == []
    violations = replay(tape, "no_fsync_sink", plan).violations
    assert "no_loss" in {violation.invariant for violation in violations}


def test_restart_without_crash_redelivers_uncommitted_batches(tmp_path: Path) -> None:
    tape = make_tape(tmp_path)
    plan = [
        {"at_ns": 1_500_000, "kind": "kill_node", "args": {"node": "consumer"}},
        {"at_ns": 2_000_000, "kind": "restart_node", "args": {"node": "consumer"}},
    ]
    result = replay(tape, "correct", plan)
    assert result.violations == []
    assert result.stop_reason == "idle"


def test_partition_delays_deliveries_without_losing_them(tmp_path: Path) -> None:
    tape = make_tape(tmp_path)
    plan = [
        {
            "at_ns": 0,
            "kind": "partition",
            "args": {
                "group_a": ["broker"],
                "group_b": ["consumer"],
                "duration_ns": 5_000_000,
            },
        }
    ]
    result = replay(tape, "correct", plan)
    assert result.violations == []


def test_generated_plans_are_sized_to_the_tape(tmp_path: Path) -> None:
    tape = make_tape(tmp_path)
    scenario = TapeScenario(tape, TapedConsumer("correct"), TapedConsumerProjector())
    assert scenario.fault_window_ns() == tape.duration_ns + 5_000_000
    result = run(scenario, 0)
    assert result.plan
    assert all(fault["at_ns"] <= scenario.fault_window_ns() for fault in result.plan)


def test_live_recording_roundtrips_into_replay(tmp_path: Path) -> None:
    path = tmp_path / "live-tape.jsonl"
    recorded = record_demo(
        path,
        rows=30,
        batch_size=10,
        jitter_ns=200_000,
        seed=3,
    )
    loaded = Tape.load(path)
    assert loaded.program == PROGRAM_REF
    assert loaded.projector == PROJECTOR_REF
    assert len(loaded.deliveries) == 3
    assert [item.t_ns for item in loaded.deliveries] == sorted(
        item.t_ns for item in loaded.deliveries
    )
    assert loaded.hash == recorded.hash

    first = replay(loaded, "correct")
    assert first.violations == []
    second = replay(loaded, "correct")
    assert second.trace_hash == first.trace_hash


def test_shrink_reduces_an_injected_tape_failure(tmp_path: Path) -> None:
    tape = make_tape(tmp_path)
    scenario = TapeScenario(tape, TapedConsumer("commit_before_write"), TapedConsumerProjector())
    plan = [
        {
            "at_ns": 0,
            "kind": "stall_disk",
            "args": {"node": "consumer", "duration_ns": 10_000_000},
        },
        {"at_ns": 5_000_000, "kind": "kill_node", "args": {"node": "consumer"}},
        {"at_ns": 6_000_000, "kind": "restart_node", "args": {"node": "consumer"}},
    ]
    minimal = shrink(scenario, 0, plan)
    assert len(minimal) <= 3
    reduced = run(scenario, 0, plan=[fault.to_json() for fault in minimal])
    assert "no_loss" in {violation.invariant for violation in reduced.violations}
