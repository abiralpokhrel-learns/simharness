"""Kafka broker model: assignment, commits, rebalances and node lifecycle."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from pathlib import Path
from typing import cast

from consumer_sink.model import SourceRow, make_source_rows
from simharness.kafka import ShadowKafkaConsumer
from simharness.kafka_broker import KafkaBrokerModel
from simharness.runner import RunResult, _execute
from simharness.tape import Tape
from simharness.taped import TapeScenario
from simharness.world import World
from taped_consumer.program import TapedConsumer, TapedConsumerProjector, encode_batch
from test_kafka_shadow import Clock, FakeMessage, FakeTP, writer

PartitionSpec = list[tuple[str, int]]


class ScriptedConsumer:
    """A fake client whose poll calls replay a deterministic action script."""

    def __init__(self) -> None:
        self.actions: list[tuple[str, object]] = []
        self._on_assign: Callable[[object, Sequence[object]], None] | None = None
        self._on_revoke: Callable[[object, Sequence[object]], None] | None = None
        self._on_lost: Callable[[object, Sequence[object]], None] | None = None
        self._assignment: list[FakeTP] = []

    def subscribe(
        self,
        topics: Sequence[str],
        *,
        on_assign: Callable[[object, Sequence[object]], None] | None = None,
        on_revoke: Callable[[object, Sequence[object]], None] | None = None,
        on_lost: Callable[[object, Sequence[object]], None] | None = None,
    ) -> None:
        del topics
        self._on_assign = on_assign
        self._on_revoke = on_revoke
        self._on_lost = on_lost
        self._assignment = []

    def poll(self, timeout: float) -> object | None:
        del timeout
        if not self.actions:
            return None
        kind, payload = self.actions.pop(0)
        if kind in {"assign", "revoke", "lost"}:
            partitions = [
                FakeTP(topic, partition)
                for topic, partition in cast(PartitionSpec, payload)
            ]
            if kind == "assign":
                self._assignment = partitions
                callback = self._on_assign
            elif kind == "revoke":
                self._assignment = []
                callback = self._on_revoke
            else:
                self._assignment = []
                callback = self._on_lost
            if callback is not None:
                callback(self, partitions)
            return None
        if kind == "message":
            return cast(FakeMessage, payload)
        if kind == "empty":
            return None
        raise AssertionError(f"unknown scripted action {kind!r}")

    def commit(
        self,
        offsets: Sequence[object] | None = None,
        asynchronous: bool = True,
    ) -> object:
        del asynchronous
        return self._assignment if offsets is None else list(offsets)

    def assignment(self) -> Sequence[object]:
        return self._assignment

    def close(self) -> None:
        return None


def record_tape(path: Path, script: list[tuple[str, object]]) -> Tape:
    """Build a v2 tape through the real shadow wrapper and a scripted fake client."""
    inner = ScriptedConsumer()
    tape_writer = writer(path)
    shadow = ShadowKafkaConsumer(inner, tape_writer, clock=Clock())
    shadow.subscribe(["orders"])
    for kind, payload in script:
        if kind == "commit":
            shadow.commit(offsets=cast(Sequence[object], payload), asynchronous=False)
        elif kind == "close":
            shadow.close()
        else:
            inner.actions.append((kind, payload))
            shadow.poll(0.1)
    if not script or script[-1][0] != "close":
        shadow.close()
    tape_writer.close()
    return Tape.load(path)


def event_time(tape: Tape, op: str, index: int = 0) -> int:
    times = [event.t_ns for event in tape.events if event.op == op]
    assert times, f"tape has no {op} event"
    return times[index]


def first_record_time(tape: Tape) -> int:
    for event in tape.events:
        if event.op == "poll" and event.data.get("records"):
            return event.t_ns
    raise AssertionError("tape has no poll with records")


def message(row: SourceRow) -> FakeMessage:
    return FakeMessage(
        "orders",
        row["partition"],
        row["offset"],
        value=encode_batch([row]),
    )


def commit_next(partition: int, next_offset: int) -> list[FakeTP]:
    return [FakeTP("orders", partition, next_offset)]


def replay_v2(tape: Tape, plan: list[dict[str, object]] | None = None) -> tuple[World, RunResult]:
    scenario = TapeScenario(tape, TapedConsumer("correct"), TapedConsumerProjector())
    return _execute(scenario, 0, plan)


def test_model_never_serves_a_partition_to_a_non_owner(tmp_path: Path) -> None:
    tape = record_tape(
        tmp_path / "assignment.jsonl",
        [
            ("assign", [("orders", 0)]),
            ("message", FakeMessage("orders", 0, 0, value=b"a")),
            ("message", FakeMessage("orders", 1, 0, value=b"b")),
            ("close", {}),
        ],
    )
    model = KafkaBrokerModel.from_tape(tape)
    model.advance(tape.duration_ns)

    assert model.owner("orders", 0) == "consumer"
    assert model.owner("orders", 1) is None
    record = model.next_record("consumer")
    assert record is not None
    assert (record.topic, record.partition, record.offset) == ("orders", 0, 0)
    model.mark_delivered(record)
    assert model.next_record("consumer") is None

    model.assign([("orders", 1)], consumer="other")
    assert model.owner("orders", 1) == "other"
    assert model.next_record("consumer") is None
    other = model.next_record("other")
    assert other is not None
    assert (other.partition, other.offset) == (1, 0)


def test_revoke_pauses_until_assign_and_resumes_from_commit(tmp_path: Path) -> None:
    tape = record_tape(
        tmp_path / "revoke.jsonl",
        [
            ("assign", [("orders", 0)]),
            ("message", FakeMessage("orders", 0, 0, value=b"a")),
            ("commit", commit_next(0, 1)),
            ("revoke", [("orders", 0)]),
            ("message", FakeMessage("orders", 0, 1, value=b"b")),
            ("assign", [("orders", 0)]),
            ("message", FakeMessage("orders", 0, 2, value=b"c")),
            ("close", {}),
        ],
    )
    model = KafkaBrokerModel.from_tape(tape)
    revoke_ns = event_time(tape, "revoke")
    assign_ns = event_time(tape, "assign", 1)

    model.advance(first_record_time(tape))
    delivered = model.next_record("consumer")
    assert delivered is not None and delivered.offset == 0
    model.mark_delivered(delivered)

    model.advance(revoke_ns)
    assert model.committed_offset("orders", 0) == 0
    assert model.owner("orders", 0) is None
    assert model.is_paused("orders", 0)
    assert model.next_record("consumer") is None

    model.advance(assign_ns)
    assert model.owner("orders", 0) == "consumer"
    record = model.next_record("consumer")
    assert record is not None
    assert (record.partition, record.offset) == (0, 1)
    model.mark_delivered(record)
    assert model.next_record("consumer") is None


def test_uncommitted_delivery_is_redelivered_after_revoke(tmp_path: Path) -> None:
    tape = record_tape(
        tmp_path / "uncommitted-revoke.jsonl",
        [
            ("assign", [("orders", 0)]),
            ("message", FakeMessage("orders", 0, 0, value=b"a")),
            ("revoke", [("orders", 0)]),
            ("assign", [("orders", 0)]),
            ("message", FakeMessage("orders", 0, 1, value=b"b")),
            ("close", {}),
        ],
    )
    model = KafkaBrokerModel.from_tape(tape)
    model.advance(first_record_time(tape))
    record = model.next_record("consumer")
    assert record is not None
    model.mark_delivered(record)

    model.advance(event_time(tape, "revoke"))
    assert model.next_record("consumer") is None

    model.advance(event_time(tape, "assign", 1))
    redelivered = model.next_record("consumer")
    assert redelivered is not None
    assert redelivered.offset == 0


def test_committed_offsets_only_advance_on_commit_events(tmp_path: Path) -> None:
    tape = record_tape(
        tmp_path / "commits.jsonl",
        [
            ("assign", [("orders", 0)]),
            ("message", FakeMessage("orders", 0, 0, value=b"a")),
            ("message", FakeMessage("orders", 0, 1, value=b"b")),
            ("commit", commit_next(0, 1)),
            ("message", FakeMessage("orders", 0, 2, value=b"c")),
            ("close", {}),
        ],
    )
    model = KafkaBrokerModel.from_tape(tape)
    commit_ns = event_time(tape, "commit")
    model.advance(commit_ns - 1)

    first = model.next_record("consumer")
    assert first is not None and first.offset == 0
    model.mark_delivered(first)
    second = model.next_record("consumer")
    assert second is not None and second.offset == 1
    model.mark_delivered(second)
    assert model.committed_offset("orders", 0) == -1
    model.restart_consumer()
    redelivered = model.next_record("consumer")
    assert redelivered is not None and redelivered.offset == 0

    model.advance(commit_ns)
    assert model.committed_offset("orders", 0) == 0
    assert model.committed_offset("orders", 1) == -1
    model.commit(("orders", 1), 7)
    assert model.committed_offset("orders", 1) == 7
    assert model.committed_offset("orders", 0) == 0
    model.restart_consumer()
    resumed = model.next_record("consumer")
    assert resumed is not None
    assert resumed.offset == 1


def test_mid_tape_rebalance_and_lost_membership(tmp_path: Path) -> None:
    tape = record_tape(
        tmp_path / "rebalance.jsonl",
        [
            ("assign", [("orders", 0)]),
            ("message", FakeMessage("orders", 0, 0, value=b"a")),
            ("revoke", [("orders", 0)]),
            ("assign", [("orders", 1)]),
            ("lost", [("orders", 1)]),
            ("assign", [("orders", 1)]),
            ("message", FakeMessage("orders", 1, 0, value=b"b")),
            ("close", {}),
        ],
    )
    model = KafkaBrokerModel.from_tape(tape)
    first_assign = event_time(tape, "assign")
    revoke_ns = event_time(tape, "revoke")
    lost_ns = event_time(tape, "lost")

    model.advance(revoke_ns)
    assert model.owner("orders", 0) is None
    assert model.owner("orders", 1) is None

    model.advance(lost_ns)
    assert "consumer" not in model.group_members
    assert model.generation >= 2

    model.advance(tape.duration_ns)
    assert model.owner("orders", 0) is None
    assert model.owner("orders", 1) == "consumer"
    record = model.next_record("consumer")
    assert record is not None
    assert (record.partition, record.offset) == (1, 0)
    assert first_assign < revoke_ns


def test_broker_liveness_pauses_and_resumes_delivery(tmp_path: Path) -> None:
    tape = record_tape(
        tmp_path / "liveness.jsonl",
        [
            ("assign", [("orders", 0)]),
            ("message", FakeMessage("orders", 0, 0, value=b"a")),
            ("close", {}),
        ],
    )
    model = KafkaBrokerModel.from_tape(tape)
    model.advance(tape.duration_ns)
    model.set_broker_alive(False)
    assert not model.broker_alive
    assert model.next_record("consumer") is None
    assert model.next_wake_ns("consumer") is None

    model.set_broker_alive(True)
    record = model.next_record("consumer")
    assert record is not None
    assert record.offset == 0


def test_consumer_restart_resumes_at_committed_offsets(tmp_path: Path) -> None:
    tape = record_tape(
        tmp_path / "restart.jsonl",
        [
            ("assign", [("orders", 0)]),
            ("message", FakeMessage("orders", 0, 0, value=b"a")),
            ("message", FakeMessage("orders", 0, 1, value=b"b")),
            ("message", FakeMessage("orders", 0, 2, value=b"c")),
            ("close", {}),
        ],
    )
    model = KafkaBrokerModel.from_tape(tape)
    model.advance(tape.duration_ns)

    first = model.next_record("consumer")
    assert first is not None and first.offset == 0
    model.mark_delivered(first)
    model.commit(("orders", 0), 0)

    uncommitted = model.next_record("consumer")
    assert uncommitted is not None and uncommitted.offset == 1
    model.mark_delivered(uncommitted)

    model.restart_consumer()
    redelivered = model.next_record("consumer")
    assert redelivered is not None and redelivered.offset == 1

    model.commit(("orders", 0), 1)
    model.restart_consumer()
    resumed = model.next_record("consumer")
    assert resumed is not None and resumed.offset == 2


def test_v2_delivery_tape_replays_through_tapescenario(tmp_path: Path) -> None:
    rows = make_source_rows(4, 2)
    tape = record_tape(
        tmp_path / "scenario.jsonl",
        [
            ("assign", [("orders", 0), ("orders", 1)]),
            ("message", message(rows[0])),
            ("commit", commit_next(0, 1)),
            ("message", message(rows[1])),
            ("commit", commit_next(1, 1)),
            ("revoke", [("orders", 0)]),
            ("assign", [("orders", 0)]),
            ("message", message(rows[2])),
            ("commit", commit_next(0, 2)),
            ("message", message(rows[3])),
            ("commit", commit_next(1, 2)),
            ("close", {}),
        ],
    )
    scenario = TapeScenario(tape, TapedConsumer("correct"), TapedConsumerProjector())
    world, result = _execute(scenario, 0, [])
    state = scenario.final_state(world)

    assert result.violations == []
    assert result.stop_reason == "idle"
    assert {(row["partition"], row["offset"]) for row in state["source"]} == {
        (row["partition"], row["offset"]) for row in rows
    }
    assert {(row["partition"], row["offset"]) for row in state["sink"]} == {
        (row["partition"], row["offset"]) for row in rows
    }
    assert state["commits"]

    second_scenario = TapeScenario(tape, TapedConsumer("correct"), TapedConsumerProjector())
    again_world, again = _execute(second_scenario, 0, [])
    assert again.trace_hash == result.trace_hash
    assert second_scenario.final_state(again_world) == scenario.final_state(world)


def test_broker_kill_pauses_and_restart_resumes_scenario(tmp_path: Path) -> None:
    rows = make_source_rows(2, 1)
    tape = record_tape(
        tmp_path / "broker-kill.jsonl",
        [
            ("assign", [("orders", 0)]),
            ("message", message(rows[0])),
            ("commit", commit_next(0, 1)),
            ("message", message(rows[1])),
            ("commit", commit_next(0, 2)),
            ("close", {}),
        ],
    )
    plan: list[dict[str, object]] = [
        {"at_ns": 3_000_000, "kind": "kill_node", "args": {"node": "broker"}},
        {"at_ns": 8_000_000, "kind": "restart_node", "args": {"node": "broker"}},
    ]
    scenario = TapeScenario(tape, TapedConsumer("correct"), TapedConsumerProjector())
    world, result = _execute(scenario, 0, plan)
    state = scenario.final_state(world)

    assert result.violations == []
    assert result.stop_reason == "idle"
    assert len(state["sink"]) == len(rows)
    deliveries = [event.t_ns for event in world.trace.events if event.kind == "deliver"]
    assert deliveries
    assert all(not (3_000_000 < at_ns < 8_000_000) for at_ns in deliveries)


def test_consumer_kill_restarts_from_committed_offsets_scenario(tmp_path: Path) -> None:
    rows = make_source_rows(3, 1)
    tape = record_tape(
        tmp_path / "consumer-kill.jsonl",
        [
            ("assign", [("orders", 0)]),
            ("message", message(rows[0])),
            ("commit", commit_next(0, 1)),
            ("message", message(rows[1])),
            ("commit", commit_next(0, 2)),
            ("message", message(rows[2])),
            ("commit", commit_next(0, 3)),
            ("close", {}),
        ],
    )
    plan: list[dict[str, object]] = [
        {"at_ns": 5_000_000, "kind": "kill_node", "args": {"node": "consumer"}},
        {"at_ns": 7_000_000, "kind": "restart_node", "args": {"node": "consumer"}},
    ]
    scenario = TapeScenario(tape, TapedConsumer("correct"), TapedConsumerProjector())
    world, result = _execute(scenario, 0, plan)
    state = scenario.final_state(world)

    assert result.violations == []
    assert result.stop_reason == "idle"
    assert len(state["sink"]) == len(rows)
    restarts = [
        event
        for event in world.trace.events
        if event.detail.get("action") == "tape_restart"
    ]
    assert len(restarts) == 1
    assert restarts[0].detail["committed"] == [["orders", 0, 0]]
