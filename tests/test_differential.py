"""Differential replay and perturbed-clock checks."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from consumer_sink.model import PARTITIONS, SinkRow, make_source_rows
from simharness.cli import main
from simharness.differential import (
    DifferentialRunner,
    clock_independent_trace_hash,
)
from simharness.ports import ConsumerIO, EndOfStream
from simharness.tape import Tape, TapeWriter
from simharness.taped import TapeIO
from simharness.trace import canonical_json
from simharness.verify import row_checksum
from simharness.world import World
from taped_consumer.program import (
    PROGRAM_REF,
    PROJECTOR_REF,
    TapedConsumer,
    TapedConsumerProjector,
    encode_batch,
)

ROWS = 40
BATCH_SIZE = 10
DELIVERY_SPACING_NS = 1_000_000


def make_tape(tmp_path: Path, name: str = "tape.jsonl") -> Tape:
    path = tmp_path / name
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


class WrongTransformConsumer(TapedConsumer):
    """The reference consumer with a deliberately wrong value transform."""

    async def _write_batch(self, io: ConsumerIO, batch: list[SinkRow]) -> None:
        wrong = [
            SinkRow(
                partition=row["partition"],
                offset=row["offset"],
                key=row["key"],
                value=row["value"] + 1,
                checksum=row_checksum(row["value"] + 1),
            )
            for row in batch
        ]
        await super()._write_batch(io, wrong)


class ClockConsumer:
    """A program whose sink state records the virtual clock at delivery time."""

    name = "clock_consumer"

    async def run(self, io: ConsumerIO) -> None:
        await io.sleep(1_000_000)
        while True:
            try:
                delivery = await io.receive()
            except EndOfStream:
                return
            entry = {"cursor": delivery.cursor, "now_ns": io.now_ns()}
            await io.append(
                "/sink/clock", canonical_json(entry).encode("ascii") + b"\n"
            )


class ClockProjector:
    """Project the clock readings, so wall-clock dependence reaches final state."""

    def __call__(self, tape: Tape, io: TapeIO, world: World) -> dict[str, Any]:
        del tape
        data = world.nodes[io.node.name].disk.snapshot().get("/sink/clock", b"")
        readings = [json.loads(line) for line in data.splitlines() if line.strip()]
        return {"clock": readings}


def test_wrong_model_transform_is_reported_with_the_differing_key(
    tmp_path: Path,
) -> None:
    tape = make_tape(tmp_path)
    runner = DifferentialRunner(
        tape,
        TapedConsumer("correct"),
        WrongTransformConsumer("correct"),
        projector=TapedConsumerProjector(),
    )
    result = runner.compare()

    assert result.equal is False
    assert result.first_differing_key == "sink"
    assert result.differing_key == "sink"
    assert result.baseline_state["sink"] != result.candidate_state["sink"]
    assert "modelling bug" in result.message


def test_same_program_twice_is_equal_with_identical_trace_hashes(
    tmp_path: Path,
) -> None:
    tape = make_tape(tmp_path)
    runner = DifferentialRunner(
        tape,
        TapedConsumer("correct"),
        TapedConsumer("correct"),
        projector=TapedConsumerProjector(),
    )
    result = runner.compare()

    assert result.equal is True
    assert result.first_differing_key is None
    assert result.baseline_trace_hash == result.candidate_trace_hash
    assert result.program_trace_hash == result.model_trace_hash
    assert result.baseline_state == result.candidate_state


def test_shifted_and_jittered_clocks_are_equal_for_a_deterministic_program(
    tmp_path: Path,
) -> None:
    tape = make_tape(tmp_path)
    runner = DifferentialRunner(
        tape,
        TapedConsumer("correct"),
        TapedConsumer("correct"),
        projector=TapedConsumerProjector(),
        seed=7,
    )

    shifted = runner.shifted(5_000_000)
    assert shifted.equal is True
    assert shifted.first_differing_key is None
    assert shifted.baseline_trace_hash == shifted.candidate_trace_hash
    # The virtual clock really moved even though the outcome did not.
    assert shifted.baseline_raw_trace_hash != shifted.candidate_raw_trace_hash

    jittered = runner.jittered(500_000)
    assert jittered.equal is True
    assert jittered.first_differing_key is None
    assert jittered.baseline_trace_hash == jittered.candidate_trace_hash
    assert jittered.baseline_raw_trace_hash != jittered.candidate_raw_trace_hash


def test_perturbed_replays_are_deterministic(tmp_path: Path) -> None:
    tape = make_tape(tmp_path)
    runner = DifferentialRunner(
        tape,
        TapedConsumer("correct"),
        TapedConsumer("correct"),
        projector=TapedConsumerProjector(),
        seed=11,
    )
    first = runner.shifted(3_000_000)
    second = runner.shifted(3_000_000)
    assert first == second

    first_jitter = runner.jittered(1_000_000)
    second_jitter = runner.jittered(1_000_000)
    assert first_jitter == second_jitter


def test_wall_clock_dependent_program_diverges_under_perturbation(
    tmp_path: Path,
) -> None:
    tape = make_tape(tmp_path)
    runner = DifferentialRunner(
        tape,
        ClockConsumer(),
        ClockConsumer(),
        projector=ClockProjector(),
        seed=3,
    )

    # Replaying normally is equal: same tape and same program.
    assert runner.compare().equal is True

    shifted = runner.shifted(5_000_000)
    assert shifted.equal is False
    assert shifted.first_differing_key == "clock"
    assert shifted.suspect == ("wall_clock",)
    assert "wall_clock" in shifted.suspect_reason

    jittered = runner.jittered(5_000_000)
    assert jittered.equal is False
    assert jittered.first_differing_key == "clock"


def test_clock_independent_trace_hash_ignores_only_timestamps() -> None:
    from simharness.trace import Event

    first = [Event(0, 5, "app", "consumer", {"action": "x", "value": 1})]
    shifted = [Event(0, 500, "app", "consumer", {"action": "x", "value": 1})]
    changed = [Event(0, 500, "app", "consumer", {"action": "x", "value": 2})]

    assert clock_independent_trace_hash(first) == clock_independent_trace_hash(shifted)
    assert clock_independent_trace_hash(first) != clock_independent_trace_hash(changed)


def test_differential_cli_on_a_recorded_tape(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    tape_path = tmp_path / "tape.jsonl"
    make_tape(tmp_path)

    code = main(
        [
            "differential",
            "--tape",
            str(tape_path),
            "--perturb-ms",
            "5",
        ]
    )
    assert code == 0
    assert capsys.readouterr().out.strip() == "equal"
