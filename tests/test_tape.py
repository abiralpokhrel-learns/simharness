"""Tape format: hash-chained recording, validation and corruption detection."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from simharness.tape import (
    TAPE_FORMAT,
    TAPE_GENESIS,
    Tape,
    TapeError,
    TapeWriter,
    _hash_record,
)


def write_sample(path: Path, *, payloads: tuple[bytes, ...] = (b"one", b"two")) -> Path:
    with TapeWriter(
        path,
        program="demo.program:Program",
        projector="demo.program:Projector",
        meta={"scenario": "unit", "rows": 3},
    ) as writer:
        for index, payload in enumerate(payloads):
            writer.append(index * 1_000_000, payload)
    return path


def test_roundtrip_preserves_deliveries_and_metadata(tmp_path: Path) -> None:
    path = write_sample(tmp_path / "tape.jsonl")
    tape = Tape.load(path)
    assert tape.program == "demo.program:Program"
    assert tape.projector == "demo.program:Projector"
    assert tape.stream == "batches"
    assert tape.meta == {"scenario": "unit", "rows": 3}
    assert [(item.seq, item.t_ns, item.payload) for item in tape.deliveries] == [
        (0, 0, b"one"),
        (1, 1_000_000, b"two"),
    ]
    assert tape.duration_ns == 1_000_000
    assert len(tape.hash) == 64


def test_hash_chain_is_deterministic(tmp_path: Path) -> None:
    first = Tape.load(write_sample(tmp_path / "one.jsonl"))
    second = Tape.load(write_sample(tmp_path / "two.jsonl"))
    assert first.hash == second.hash
    assert first.deliveries == second.deliveries


def test_empty_tape_is_valid_and_closes(tmp_path: Path) -> None:
    path = tmp_path / "empty.jsonl"
    with TapeWriter(path, program="p") as writer:
        hash_value = writer.close()
    tape = Tape.load(path)
    assert tape.deliveries == ()
    assert tape.duration_ns == 0
    assert tape.hash == hash_value


def test_aborted_recording_cannot_validate(tmp_path: Path) -> None:
    path = tmp_path / "aborted.jsonl"
    writer = TapeWriter(path, program="p")
    writer.append(0, b"partial")
    writer.abort()
    with pytest.raises(TapeError, match="truncated"):
        Tape.load(path)


def test_tampered_payload_is_rejected(tmp_path: Path) -> None:
    path = write_sample(tmp_path / "tape.jsonl")
    lines = path.read_text(encoding="utf-8").splitlines()
    record = json.loads(lines[1])
    record["payload"] = "dGFtcGVyZWQ="  # "tampered"
    lines[1] = json.dumps(record)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    with pytest.raises(TapeError, match="hash mismatch"):
        Tape.load(path)


def test_tampered_time_is_rejected(tmp_path: Path) -> None:
    path = write_sample(tmp_path / "tape.jsonl")
    lines = path.read_text(encoding="utf-8").splitlines()
    record = json.loads(lines[2])
    record["t_ns"] = 5
    lines[2] = json.dumps(record)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    with pytest.raises(TapeError, match="hash mismatch"):
        Tape.load(path)


def test_truncated_tape_is_rejected(tmp_path: Path) -> None:
    path = write_sample(tmp_path / "tape.jsonl")
    lines = path.read_text(encoding="utf-8").splitlines()
    path.write_text("\n".join(lines[:-1]) + "\n", encoding="utf-8")
    with pytest.raises(TapeError, match="truncated"):
        Tape.load(path)


def test_records_after_end_are_rejected(tmp_path: Path) -> None:
    path = write_sample(tmp_path / "tape.jsonl")
    lines = path.read_text(encoding="utf-8").splitlines()
    path.write_text("\n".join([*lines, lines[-1]]) + "\n", encoding="utf-8")
    with pytest.raises(TapeError, match="records after the end"):
        Tape.load(path)


def test_bad_header_and_version_are_rejected(tmp_path: Path) -> None:
    path = write_sample(tmp_path / "tape.jsonl")
    lines = path.read_text(encoding="utf-8").splitlines()
    header = json.loads(lines[0])
    header["format"] = "other"
    path.write_text(json.dumps(header) + "\n", encoding="utf-8")
    with pytest.raises(TapeError, match="unsupported tape format"):
        Tape.load(path)

    header = json.loads(lines[0])
    header["version"] = 99
    path.write_text(json.dumps(header) + "\n", encoding="utf-8")
    with pytest.raises(TapeError, match="unsupported tape version"):
        Tape.load(path)


def test_invalid_base64_and_unknown_records_are_rejected(tmp_path: Path) -> None:
    path = write_sample(tmp_path / "tape.jsonl")
    lines = path.read_text(encoding="utf-8").splitlines()
    record = json.loads(lines[1])
    record["payload"] = "not base64!"
    lines[1] = json.dumps(record)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    with pytest.raises(TapeError, match="invalid base64"):
        Tape.load(path)

    path = write_sample(tmp_path / "other.jsonl")
    lines = path.read_text(encoding="utf-8").splitlines()
    lines.insert(1, json.dumps({"type": "mystery", "hash": "0" * 64}))
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    with pytest.raises(TapeError, match="unknown record type"):
        Tape.load(path)


def test_writer_rejects_bad_times_payloads_and_meta(tmp_path: Path) -> None:
    with TapeWriter(tmp_path / "a.jsonl", program="p") as writer:
        with pytest.raises(ValueError, match="non-negative"):
            writer.append(-1, b"x")
        with pytest.raises(TypeError, match="bytes"):
            writer.append(0, "text")  # type: ignore[arg-type]
        writer.append(10, b"x")
        with pytest.raises(ValueError, match="decrease"):
            writer.append(5, b"y")

    with pytest.raises(TapeError, match="floats"):
        TapeWriter(tmp_path / "b.jsonl", program="p", meta={"ratio": 1.5})
    with pytest.raises(ValueError, match="program"):
        TapeWriter(tmp_path / "c.jsonl", program="")


def test_context_manager_aborts_a_failed_recording(tmp_path: Path) -> None:
    path = tmp_path / "exploding.jsonl"
    with pytest.raises(RuntimeError, match="boom"), TapeWriter(path, program="p") as writer:
        writer.append(0, b"x")
        raise RuntimeError("boom")
    with pytest.raises(TapeError, match="truncated"):
        Tape.load(path)


def write_event_tape(path: Path) -> Path:
    with TapeWriter(
        path,
        program="demo.kafka:Consumer",
        stream=None,
        meta={"topic": "orders"},
        config={"bootstrap.servers": "localhost:9092", "group.id": "shadow"},
        nondeterminism=["wall_clock", "broker_assignment", "poll_batch_boundaries"],
    ) as writer:
        writer.event(0, "subscribe", {"topics": ["orders"]})
        writer.event(10, "poll", {"records": []})
        writer.event(20, "commit", {"offsets": [{"topic": "orders", "partition": 0, "offset": 3}]})
    return path


def test_event_tape_roundtrip(tmp_path: Path) -> None:
    tape = Tape.load(write_event_tape(tmp_path / "events.jsonl"))
    assert tape.version == 2
    assert tape.stream is None
    assert tape.deliveries == ()
    assert [event.op for event in tape.events] == ["subscribe", "poll", "commit"]
    assert tape.events[0].data == {"topics": ["orders"]}
    assert tape.events[2].data["offsets"][0]["offset"] == 3
    assert tape.config["group.id"] == "shadow"
    assert tape.nondeterminism == (
        "wall_clock",
        "broker_assignment",
        "poll_batch_boundaries",
    )
    assert tape.duration_ns == 20
    assert len(tape.hash) == 64


def test_event_tape_detects_tampering(tmp_path: Path) -> None:
    path = write_event_tape(tmp_path / "events.jsonl")
    lines = path.read_text(encoding="utf-8").splitlines()
    record = json.loads(lines[1])
    record["op"] = "poll"
    lines[1] = json.dumps(record)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    with pytest.raises(TapeError, match="hash mismatch"):
        Tape.load(path)


def test_event_tape_validates_events_and_metadata(tmp_path: Path) -> None:
    with TapeWriter(tmp_path / "a.jsonl", program="p", stream=None) as writer:
        with pytest.raises(ValueError, match="op"):
            writer.event(0, "", {})
        with pytest.raises(TapeError, match="floats"):
            writer.event(0, "poll", {"ratio": 1.5})
        with pytest.raises(ValueError, match="decrease"):
            writer.event(5, "poll", {})
            writer.event(1, "poll", {})

    with pytest.raises(ValueError, match="nondeterminism"):
        TapeWriter(tmp_path / "b.jsonl", program="p", stream=None, nondeterminism="clock")
    with pytest.raises(TapeError, match="unique"):
        TapeWriter(
            tmp_path / "c.jsonl",
            program="p",
            stream=None,
            nondeterminism=["clock", "clock"],
        )
    with pytest.raises(ValueError, match="config and nondeterminism"):
        TapeWriter(tmp_path / "d.jsonl", program="p", config={"a": 1})

    with (
        TapeWriter(tmp_path / "e.jsonl", program="p") as delivery_writer,
        pytest.raises(RuntimeError, match="event tapes"),
    ):
        delivery_writer.event(0, "poll", {})
    with (
        TapeWriter(tmp_path / "f.jsonl", program="p", stream=None) as event_writer,
        pytest.raises(RuntimeError, match="delivery tapes"),
    ):
        event_writer.append(0, b"x")


def test_event_tape_rejects_unknown_records_and_truncation(tmp_path: Path) -> None:
    path = write_event_tape(tmp_path / "events.jsonl")
    lines = path.read_text(encoding="utf-8").splitlines()
    lines.insert(1, json.dumps({"type": "mystery", "hash": "0" * 64}))
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    with pytest.raises(TapeError, match="unknown record type"):
        Tape.load(path)

    path = write_event_tape(tmp_path / "truncated.jsonl")
    lines = path.read_text(encoding="utf-8").splitlines()
    path.write_text("\n".join(lines[:-1]) + "\n", encoding="utf-8")
    with pytest.raises(TapeError, match="truncated"):
        Tape.load(path)


def test_header_hash_uses_the_documented_seed() -> None:
    header = {"type": "header", "format": TAPE_FORMAT}
    expected = _hash_record(TAPE_GENESIS, header)
    assert len(expected) == 32
