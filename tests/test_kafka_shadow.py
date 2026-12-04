"""Kafka shadow recorder: complete interaction capture with a fake client."""

from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from pathlib import Path

import pytest

from simharness.cli import main
from simharness.kafka import (
    KAFKA_NONDETERMINISM,
    KafkaTapeError,
    ShadowKafkaConsumer,
    ShadowKafkaProducer,
    encode_partition,
    kafka_tape_writer,
    sanitize_config,
    verify_shadow_tape,
)
from simharness.tape import Tape, TapeWriter


class FakeError:
    def __init__(self, message: str, code: int = 0, fatal: bool = False) -> None:
        self._message = message
        self._code = code
        self._fatal = fatal

    def str(self) -> str:
        return self._message

    def code(self) -> int:
        return self._code

    def fatal(self) -> bool:
        return self._fatal


class FakeTP:
    def __init__(self, topic: str, partition: int, offset: int | None = None) -> None:
        self.topic = topic
        self.partition = partition
        self.offset = offset


class FakeMessage:
    def __init__(
        self,
        topic: str,
        partition: int,
        offset: int,
        *,
        key: bytes | None = None,
        value: bytes | None = None,
        headers: list[tuple[str, bytes | None]] | None = None,
        error: object | None = None,
    ) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._key = key
        self._value = value
        self._headers = headers
        self._error = error

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def key(self) -> bytes | None:
        return self._key

    def value(self) -> bytes | None:
        return self._value

    def timestamp(self) -> tuple[int, int]:
        return (1, 1_700_000_000_000)

    def headers(self) -> list[tuple[str, bytes | None]] | None:
        return self._headers

    def error(self) -> object | None:
        return self._error


class FakeConsumer:
    def __init__(self, messages: list[FakeMessage]) -> None:
        self._messages = list(messages)
        self._assignment: list[FakeTP] = []
        self.subscribed: list[str] = []
        self.commits: list[Sequence[object] | None] = []
        self.closed = False

    def subscribe(
        self,
        topics: Sequence[str],
        *,
        on_assign: Callable[[object, Sequence[object]], None] | None = None,
        on_revoke: Callable[[object, Sequence[object]], None] | None = None,
        on_lost: Callable[[object, Sequence[object]], None] | None = None,
    ) -> None:
        del on_revoke, on_lost
        self.subscribed = list(topics)
        self._assignment = [FakeTP(topics[0], 0)]
        if on_assign is not None:
            on_assign(self, self._assignment)

    def poll(self, timeout: float) -> object | None:
        del timeout
        return self._messages.pop(0) if self._messages else None

    def commit(
        self,
        offsets: Sequence[object] | None = None,
        asynchronous: bool = True,
    ) -> object:
        del asynchronous
        self.commits.append(offsets)
        return self._assignment if offsets is None else list(offsets)

    def assignment(self) -> Sequence[object]:
        return self._assignment

    def close(self) -> None:
        self.closed = True


class FakeProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes | None, bytes | None]] = []
        self.flushed = 0

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        on_delivery: Callable[[object | None, object | None], None] | None = None,
    ) -> None:
        self.sent.append((topic, key, value))
        if on_delivery is not None:
            on_delivery(
                None,
                FakeMessage(topic, 0, len(self.sent) - 1, key=key, value=value),
            )

    def flush(self, timeout: float = -1) -> int:
        del timeout
        self.flushed += 1
        return 0


class Clock:
    def __init__(self) -> None:
        self.now = 0

    def __call__(self) -> int:
        value = self.now
        self.now += 1_000_000
        return value


def writer(path: Path) -> TapeWriter:
    return kafka_tape_writer(
        path,
        program="kafka-shadow:orders",
        config={
            "bootstrap.servers": "localhost:9092",
            "group.id": "shadow",
            "sasl.password": "hunter2",
        },
        meta={"topic": "orders"},
    )


def test_shadow_consumer_records_every_interaction(tmp_path: Path) -> None:
    inner = FakeConsumer(
        [
            FakeMessage("orders", 0, 4, key=b"k1", value=b"v1", headers=[("trace", b"t")]),
            FakeMessage("orders", 0, 5, key=b"k2", value=b"v2"),
        ]
    )
    assigned: list[Sequence[object]] = []
    tape_writer = writer(tmp_path / "shadow.jsonl")
    shadow = ShadowKafkaConsumer(inner, tape_writer, clock=Clock())
    shadow.subscribe(["orders"], on_assign=lambda consumer, parts: assigned.append(parts))
    assert shadow.poll(0.1) is not None
    assert shadow.poll(0.1) is not None
    assert shadow.poll(0.1) is None
    shadow.commit(asynchronous=False)
    shadow.close()
    tape_writer.close()

    tape = Tape.load(tmp_path / "shadow.jsonl")
    assert tape.version == 2
    assert [event.op for event in tape.events] == [
        "subscribe",
        "assign",
        "poll",
        "poll",
        "poll",
        "commit",
        "close",
    ]
    assert assigned and encode_partition(assigned[0][0])["topic"] == "orders"
    assert tape.config["sasl.password"] == "<redacted>"
    assert tape.config["group.id"] == "shadow"
    assert tape.nondeterminism == KAFKA_NONDETERMINISM
    record = tape.events[2].data["records"][0]
    assert record["key"] == "azE="
    assert record["value"] == "djE="
    assert record["headers"] == [["trace", "dA=="]]
    assert tape.events[4].data["records"] == []
    assert tape.events[5].data["result"][0]["topic"] == "orders"
    assert inner.closed

    summary = verify_shadow_tape(tape)
    assert summary.polls == 3
    assert summary.records == 2
    assert summary.commits == 1
    assert summary.partitions == ("orders",)
    assert len(summary.digest) == 64


def test_shadow_producer_records_send_ack_and_flush(tmp_path: Path) -> None:
    tape_writer = writer(tmp_path / "producer.jsonl")
    shadow = ShadowKafkaProducer(FakeProducer(), tape_writer, clock=Clock())
    shadow.produce("out", value=b"value", key=b"key")
    shadow.flush()
    tape_writer.close()
    tape = Tape.load(tmp_path / "producer.jsonl")
    assert [event.op for event in tape.events] == [
        "produce_send",
        "produce_ack",
        "flush",
    ]
    assert tape.events[0].data["value"] == "dmFsdWU="
    assert tape.events[1].data["message"]["offset"] == 0
    assert tape.events[2].data["remaining"] == 0


def test_verifier_requires_close_and_monotonic_offsets(tmp_path: Path) -> None:
    tape_writer = writer(tmp_path / "incomplete.jsonl")
    tape_writer.event(0, "subscribe", {"topics": ["orders"]})
    tape_writer.event(1, "poll", {"records": [{"topic": "orders", "partition": 0, "offset": 5}]})
    tape_writer.close()
    with pytest.raises(KafkaTapeError, match="close"):
        verify_shadow_tape(Tape.load(tmp_path / "incomplete.jsonl"))

    tape_writer = writer(tmp_path / "backwards.jsonl")
    tape_writer.event(0, "poll", {"records": [{"topic": "orders", "partition": 0, "offset": 5}]})
    tape_writer.event(1, "poll", {"records": [{"topic": "orders", "partition": 0, "offset": 3}]})
    tape_writer.event(2, "close", {})
    tape_writer.close()
    with pytest.raises(KafkaTapeError, match="went backwards"):
        verify_shadow_tape(Tape.load(tmp_path / "backwards.jsonl"))


def test_verifier_rejects_commit_regressions(tmp_path: Path) -> None:
    tape_writer = writer(tmp_path / "commits.jsonl")
    tape_writer.event(
        0,
        "commit",
        {"offsets": [{"topic": "orders", "partition": 0, "offset": 5}], "result": None},
    )
    tape_writer.event(
        1,
        "commit",
        {"offsets": [{"topic": "orders", "partition": 0, "offset": 2}], "result": None},
    )
    tape_writer.event(2, "close", {})
    tape_writer.close()
    with pytest.raises(KafkaTapeError, match="went backwards"):
        verify_shadow_tape(Tape.load(tmp_path / "commits.jsonl"))


def test_tape_verify_cli_reports_a_summary(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    tape_writer = writer(tmp_path / "tape.jsonl")
    tape_writer.event(0, "poll", {"records": [{"topic": "orders", "partition": 0, "offset": 1}]})
    tape_writer.event(1, "close", {})
    tape_writer.close()
    assert main(["tape-verify", str(tmp_path / "tape.jsonl")]) == 0
    output = capsys.readouterr().out
    assert "2 event(s)" in output
    assert "digest:" in output


def test_tape_verify_rejects_a_delivery_tape(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with TapeWriter(tmp_path / "delivery.jsonl", program="p") as delivery_writer:
        delivery_writer.append(0, b"x")
    assert main(["tape-verify", str(tmp_path / "delivery.jsonl")]) == 2
    assert "interaction tape" in capsys.readouterr().err


def test_sanitize_config_redacts_secrets_and_encodes_partitions() -> None:
    config = sanitize_config(
        {
            "bootstrap.servers": "localhost:9092",
            "sasl.username": "user",
            "sasl.password": "secret",
            "ssl.key.password": "secret",
            "socket.timeout.ms": 1000,
            "future.value": 1.5,
        }
    )
    assert config["sasl.password"] == "<redacted>"
    assert config["ssl.key.password"] == "<redacted>"
    assert config["future.value"] == "1.5"
    assert config["socket.timeout.ms"] == 1000
    assert encode_partition(FakeTP("orders", 2, 7)) == {
        "topic": "orders",
        "partition": 2,
        "offset": 7,
    }


def test_shadow_tape_is_byte_stable_for_the_same_script(tmp_path: Path) -> None:
    def record(path: Path) -> Tape:
        tape_writer = writer(path)
        inner = FakeConsumer([FakeMessage("orders", 0, 1, value=b"v")])
        shadow = ShadowKafkaConsumer(inner, tape_writer, clock=Clock())
        shadow.subscribe(["orders"])
        shadow.poll(0.1)
        shadow.commit(asynchronous=False)
        shadow.close()
        tape_writer.close()
        return Tape.load(path)

    first = record(tmp_path / "one.jsonl")
    second = record(tmp_path / "two.jsonl")
    assert first.hash == second.hash
    assert first.events == second.events


class OffsetClock:
    def __init__(self, start: int, step: int) -> None:
        self.value = start
        self.step = step

    def __call__(self) -> int:
        current = self.value
        self.value += self.step
        return current


def test_content_digest_survives_wall_clock_perturbation(tmp_path: Path) -> None:
    def record(path: Path, clock: OffsetClock) -> Tape:
        tape_writer = writer(path)
        inner = FakeConsumer([FakeMessage("orders", 0, 1, value=b"v")])
        shadow = ShadowKafkaConsumer(inner, tape_writer, clock=clock)
        shadow.subscribe(["orders"])
        shadow.poll(0.1)
        shadow.poll(0.1)
        shadow.commit(asynchronous=False)
        shadow.close()
        tape_writer.close()
        return Tape.load(path)

    first = record(tmp_path / "clock-a.jsonl", OffsetClock(1_000, 7_000_000))
    second = record(tmp_path / "clock-b.jsonl", OffsetClock(9_000_000_000, 13))

    # Timestamps and hashes differ, but the recorded interaction content does not.
    assert [event.t_ns for event in first.events] != [event.t_ns for event in second.events]
    assert first.hash != second.hash
    assert [event.op for event in first.events] == [event.op for event in second.events]
    assert [event.data for event in first.events] == [event.data for event in second.events]
    assert (
        verify_shadow_tape(first).digest
        == verify_shadow_tape(second).digest
    )


def test_event_writer_requires_nondeterminism_inventory(tmp_path: Path) -> None:
    tape = Tape.load(_write_inventory(tmp_path / "inventory.jsonl"))
    assert tape.nondeterminism == KAFKA_NONDETERMINISM
    assert json.loads((tmp_path / "inventory.jsonl").read_text().splitlines()[0])[
        "nondeterminism"
    ] == list(KAFKA_NONDETERMINISM)


def _write_inventory(path: Path) -> Path:
    tape_writer = writer(path)
    tape_writer.event(0, "close", {})
    tape_writer.close()
    return path
