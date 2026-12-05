"""Checkpoint API and restartability checks."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from consumer_sink.model import (
    PARTITIONS,
    SinkRow,
    make_source_rows,
    transform_row,
)
from consumer_sink.store import SinkStore
from simharness.checkpoints import checkpoint_directory
from simharness.cli import main
from simharness.ports import ConsumerIO, EndOfStream
from simharness.record import RecordingIO
from simharness.restart import assert_restartable
from simharness.runner import _execute
from simharness.tape import Tape, TapeWriter
from simharness.taped import TapeIO, TapeScenario
from simharness.verify import row_checksum
from simharness.world import Node, World
from taped_consumer.live import LiveConsumerIO
from taped_consumer.program import (
    JOURNAL_PATH,
    PROGRAM_REF,
    PROJECTOR_REF,
    TapedConsumer,
    commit_offsets,
    decode_batch,
    encode_batch,
)

ROWS = 60
BATCH_SIZE = 10
DELIVERY_SPACING_NS = 1_000_000


async def _idle(node: Node) -> None:
    del node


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


def test_tape_io_checkpoint_roundtrip_survives_restart(tmp_path: Path) -> None:
    tape = make_tape(tmp_path)
    world = World(0)
    node = world.add_node("consumer", _idle)
    world.loop.run(0, 10)
    io = TapeIO(node, tape, stream="batches", broker="broker")

    async def exercise() -> None:
        assert await io.restore("cursor") is None
        await io.checkpoint("cursor", b"7")
        await io.checkpoint("nested/key", b"nested")
        assert await io.restore("cursor") == b"7"
        assert await io.restore("nested/key") == b"nested"
        assert node.disk.pending_count == 0
        assert "/checkpoints/cursor" in node.disk.durable_paths
        assert "/checkpoints/nested%2Fkey" in node.disk.durable_paths

        world.kill("consumer")
        restarted = world.restart("consumer")
        world.loop.run(0, 10)
        restarted_io = TapeIO(restarted, tape, stream="batches", broker="broker")
        assert await restarted_io.restore("cursor") == b"7"

    asyncio.run(exercise())

    events = [
        event
        for event in world.trace.events
        if event.kind == "app" and event.detail.get("action") == "checkpoint"
    ]
    assert [event.detail["key"] for event in events] == ["cursor", "nested/key"]


def test_recording_io_checkpoints_live_next_to_the_tape(tmp_path: Path) -> None:
    tape_path = tmp_path / "tape.jsonl"
    writer = TapeWriter(tape_path, program=PROGRAM_REF, projector=PROJECTOR_REF)
    inner = LiveConsumerIO([], sink_dir=tmp_path / "sink", jitter_ns=0)
    io = RecordingIO(inner, writer)

    async def exercise() -> None:
        assert await io.restore("state") is None
        await io.checkpoint("state", b"value")
        await io.checkpoint("a/b", b"nested")
        assert await io.restore("state") == b"value"
        assert await io.restore("missing") is None

    try:
        asyncio.run(exercise())
    finally:
        writer.close()

    directory = checkpoint_directory(tape_path)
    assert directory == Path(str(tape_path) + ".checkpoints")
    assert (directory / "state").read_bytes() == b"value"
    assert (directory / "a%2Fb").read_bytes() == b"nested"
    assert sorted(path.name for path in directory.iterdir()) == ["a%2Fb", "state"]


def test_live_io_checkpoint_roundtrip(tmp_path: Path) -> None:
    io = LiveConsumerIO([], sink_dir=tmp_path / "sink", jitter_ns=0)

    async def exercise() -> None:
        await io.checkpoint("key", b"value")
        assert await io.restore("key") == b"value"
        assert await io.restore("missing") is None

    asyncio.run(exercise())
    assert (tmp_path / "sink" / "checkpoints" / "key").read_bytes() == b"value"


class CheckpointProgram:
    name = "checkpoint_program"

    async def run(self, io: ConsumerIO) -> None:
        while True:
            try:
                delivery = await io.receive()
            except EndOfStream:
                return
            previous = await io.restore("count")
            count = int(previous or b"0") + 1
            await io.checkpoint("count", str(count).encode())
            await io.commit(delivery.cursor, {})


def _checkpoint_projector(tape: Tape, io: TapeIO, world: World) -> dict[str, Any]:
    del tape
    files = world.nodes[io.node.name].disk.snapshot()
    return {"files": {path: data.hex() for path, data in files.items()}}


def test_checkpoint_writes_are_traced_and_replay_deterministically(
    tmp_path: Path,
) -> None:
    tape = make_tape(tmp_path)

    def run_once() -> tuple[Any, Any, dict[str, Any]]:
        scenario = TapeScenario(tape, CheckpointProgram(), _checkpoint_projector)
        world, result = _execute(scenario, 0, [])
        return world, result, scenario.final_state(world)

    first_world, first, first_state = run_once()
    _second_world, second, second_state = run_once()
    assert first.trace_hash == second.trace_hash
    assert first_state == second_state

    events = [
        event
        for event in first_world.trace.events
        if event.kind == "app" and event.detail.get("action") == "checkpoint"
    ]
    assert [event.detail["key"] for event in events] == ["count"] * 6
    assert first_state["files"]["/checkpoints/count"] == b"6".hex()


def test_taped_consumer_passes_restart_check_at_every_kill_point(
    tmp_path: Path,
) -> None:
    tape = make_tape(tmp_path)
    for kill_at in (0, 2, 5):
        assert_restartable(TapedConsumer("correct"), tape, kill_at=kill_at, seed=0)


class InMemorySummaryConsumer:
    """Keeps an essential total only in Python memory, then writes a summary."""

    name = "in_memory_summary"

    def __init__(self) -> None:
        self.rows: list[SinkRow] = []

    async def run(self, io: ConsumerIO) -> None:
        while True:
            try:
                delivery = await io.receive()
            except EndOfStream:
                break
            rows = decode_batch(delivery.payload)
            batch = [transform_row(row) for row in rows]
            self.rows.extend(batch)
            await io.append(JOURNAL_PATH, SinkStore().batch_entry(batch))
            await io.fsync(JOURNAL_PATH)
            await io.commit(delivery.cursor, commit_offsets(rows))
        total = len(self.rows)
        summary = SinkRow(
            partition=999,
            offset=0,
            key="count",
            value=total,
            checksum=row_checksum(total),
        )
        await io.append(JOURNAL_PATH, SinkStore().batch_entry([summary]))
        await io.fsync(JOURNAL_PATH)


def test_in_memory_state_fails_restart_check_with_a_clear_message(
    tmp_path: Path,
) -> None:
    tape = make_tape(tmp_path)
    with pytest.raises(AssertionError, match="not restartable") as info:
        assert_restartable(InMemorySummaryConsumer(), tape, kill_at=2, seed=0)
    assert "'sink'" in str(info.value)
    assert "checkpoint()/restore()" in str(info.value)


def test_restart_check_cli(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    tape_path = tmp_path / "tape.jsonl"
    assert (
        main(
            [
                "record",
                "--out",
                str(tape_path),
                "--rows",
                "30",
                "--batch-size",
                "10",
                "--jitter-ms",
                "0",
            ]
        )
        == 0
    )
    capsys.readouterr()

    assert main(["restart-check", "--tape", str(tape_path), "--kill-at", "1"]) == 0
    assert "restartable at delivery 1" in capsys.readouterr().out

    assert main(["restart-check", "--tape", str(tape_path), "--kill-at", "99"]) == 2
    assert "outside" in capsys.readouterr().err
