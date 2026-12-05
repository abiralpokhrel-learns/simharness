"""Segmented tapes: thresholds, dedup, compression, gc and compatibility."""

from __future__ import annotations

import base64
import importlib.util
import json
from hashlib import sha256
from pathlib import Path
from typing import cast

import pytest

from simharness import segments
from simharness.cli import main
from simharness.segments import (
    DEFAULT_SEGMENT_RECORDS,
    MANIFEST_NAME,
    TapeGCError,
    gc_tape,
)
from simharness.tape import Tape, TapeError, TapeWriter


def manifest(path: Path) -> dict[str, object]:
    decoded: object = json.loads((path / MANIFEST_NAME).read_text(encoding="utf-8"))
    assert isinstance(decoded, dict)
    return cast(dict[str, object], decoded)


def segment_names(path: Path) -> list[str]:
    data = manifest(path)
    segments = data["segments"]
    assert isinstance(segments, list)
    return [str(item["file"]) for item in segments]


def make_segmented(
    path: Path,
    payloads: list[bytes],
    *,
    compression: str = "none",
    max_segment_records: int = 10_000,
    program: str = "demo:Program",
) -> Tape:
    with TapeWriter(
        path,
        program=program,
        segment=True,
        compression=compression,
        max_segment_records=max_segment_records,
    ) as writer:
        for index, payload in enumerate(payloads):
            writer.append(index, payload)
    return Tape.load(path)


def test_small_tape_stays_a_single_file(tmp_path: Path) -> None:
    path = tmp_path / "small.jsonl"
    with TapeWriter(path, program="p") as writer:
        writer.append(0, b"one")
        writer.append(1, b"two")
    assert path.is_file()
    tape = Tape.load(path)
    assert [delivery.payload for delivery in tape.deliveries] == [b"one", b"two"]


def test_single_file_can_be_forced_below_the_thresholds(tmp_path: Path) -> None:
    path = tmp_path / "forced.jsonl"
    with TapeWriter(
        path, program="p", segment=False, max_segment_records=1, max_segment_bytes=1
    ) as writer:
        writer.append(0, b"one")
        writer.append(1, b"two")
    assert path.is_file()
    assert len(Tape.load(path).deliveries) == 2


def test_event_threshold_segments_at_ten_thousand(tmp_path: Path) -> None:
    path = tmp_path / "events"
    with TapeWriter(path, program="p", stream=None) as writer:
        for index in range(DEFAULT_SEGMENT_RECORDS + 1):
            writer.event(index, "tick", {"index": index})
    data = manifest(path)
    listed = data["segments"]
    assert isinstance(listed, list)
    assert [item["records"] for item in listed] == [DEFAULT_SEGMENT_RECORDS, 1]
    assert len(Tape.load(path).events) == DEFAULT_SEGMENT_RECORDS + 1


def test_byte_threshold_uses_a_small_override(tmp_path: Path) -> None:
    path = tmp_path / "bytes"
    payload = b"x" * 64
    with TapeWriter(path, program="p", max_segment_bytes=100) as writer:
        for index in range(4):
            writer.append(index, payload)
    data = manifest(path)
    listed = data["segments"]
    assert isinstance(listed, list)
    assert len(listed) == 4
    assert [item["payload_bytes"] for item in listed] == [64, 64, 64, 64]
    tape = Tape.load(path)
    assert [delivery.payload for delivery in tape.deliveries] == [payload] * 4


def test_an_oversized_record_gets_its_own_segment(tmp_path: Path) -> None:
    path = tmp_path / "oversized"
    with TapeWriter(path, program="p", max_segment_bytes=10) as writer:
        writer.append(0, b"x" * 100)
        writer.append(1, b"y")
    data = manifest(path)
    listed = data["segments"]
    assert isinstance(listed, list)
    assert [item["payload_bytes"] for item in listed] == [100, 1]


def test_empty_segmented_tape_roundtrips(tmp_path: Path) -> None:
    path = tmp_path / "empty"
    with TapeWriter(path, program="p", segment=True):
        pass
    tape = Tape.load(path)
    assert tape.deliveries == ()
    data = manifest(path)
    listed = data["segments"]
    assert isinstance(listed, list)
    assert listed[0]["records"] == 0
    assert data["records"] == 0


def test_payload_dedup_stores_bytes_once(tmp_path: Path) -> None:
    path = tmp_path / "dedup"
    payload = b"repeated payload" * 100
    tape = make_segmented(path, [payload, payload])
    blobs = sorted(item.name for item in (path / "blobs").iterdir())
    assert blobs == [sha256(payload).hexdigest()]
    assert (path / "blobs" / blobs[0]).read_bytes() == payload

    segment_text = (path / segment_names(path)[0]).read_text(encoding="utf-8")
    assert base64.b64encode(payload).decode("ascii") not in segment_text
    assert '$blob' in segment_text
    assert [delivery.payload for delivery in tape.deliveries] == [payload, payload]


def test_event_payload_dedup_is_transparent(tmp_path: Path) -> None:
    path = tmp_path / "events"
    value = b"value-bytes"
    with TapeWriter(path, program="p", stream=None, segment=True, compression="none") as writer:
        for index in range(2):
            writer.event(
                index,
                "poll",
                {
                    "timeout_ms": 0,
                    "records": [
                        {
                            "topic": "orders",
                            "partition": 0,
                            "offset": index,
                            "key": "azE=",
                            "value": base64.b64encode(value).decode("ascii"),
                        }
                    ],
                },
            )
    tape = Tape.load(path)
    assert tape.events[0].data["records"][0]["value"] == base64.b64encode(value).decode(
        "ascii"
    )
    assert tape.events[1].data["records"][0]["value"] == base64.b64encode(value).decode(
        "ascii"
    )
    blobs = sorted(item.name for item in (path / "blobs").iterdir())
    assert len(blobs) == 2  # the repeated value plus the repeated key "azE="
    assert blobs[0] != blobs[1]


@pytest.mark.parametrize("codec", ["zlib", "none"])
def test_compression_roundtrip(tmp_path: Path, codec: str) -> None:
    path = tmp_path / f"codec-{codec}"
    payloads = [b"alpha", b"beta", b"gamma"]
    tape = make_segmented(path, payloads, compression=codec)
    assert manifest(path)["compression"] == codec
    assert [delivery.payload for delivery in tape.deliveries] == payloads


def test_auto_compression_uses_zstd_when_available() -> None:
    if importlib.util.find_spec("zstandard") is None:
        assert segments.choose_compression("auto") == "zlib"
    else:
        assert segments.choose_compression("auto") == "zstd"


def test_zstd_roundtrip_when_installed(tmp_path: Path) -> None:
    pytest.importorskip("zstandard")
    path = tmp_path / "zstd"
    payloads = [b"alpha", b"beta"]
    tape = make_segmented(path, payloads, compression="zstd")
    assert manifest(path)["compression"] == "zstd"
    assert [delivery.payload for delivery in tape.deliveries] == payloads


def test_explicit_zstd_falls_back_to_zlib_when_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(segments, "_zstandard", lambda: None)
    assert segments.choose_compression("zstd") == "zlib"
    path = tmp_path / "fallback-codec"
    with TapeWriter(path, program="p", segment=True, compression="zstd") as writer:
        writer.append(0, b"one")
    assert manifest(path)["compression"] == "zlib"
    assert Tape.load(path).deliveries[0].payload == b"one"


def test_segment_compression_falls_back_to_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(data: bytes, codec: str) -> bytes:
        if codec == "zlib":
            raise TapeError("compression unavailable")
        return data

    monkeypatch.setattr(segments, "_compress", fail)
    path = tmp_path / "fallback"
    with TapeWriter(path, program="p", segment=True, compression="zlib") as writer:
        writer.append(0, b"one")
    data = manifest(path)
    listed = data["segments"]
    assert data["compression"] == "zlib"
    assert isinstance(listed, list)
    assert listed[0]["compression"] == "none"
    assert Tape.load(path).deliveries[0].payload == b"one"


def test_segmented_and_single_file_have_the_same_hash(tmp_path: Path) -> None:
    single = tmp_path / "single.jsonl"
    segmented = tmp_path / "segmented"
    payloads = [b"one", b"two", b"three"]
    with TapeWriter(single, program="p", segment=False) as writer:
        for index, payload in enumerate(payloads):
            writer.append(index, payload)
    make_segmented(segmented, payloads, compression="zlib", program="p")
    assert Tape.load(single).hash == Tape.load(segmented).hash


def test_tampered_segment_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "tampered"
    make_segmented(path, [b"one", b"two"])
    name = segment_names(path)[0]
    lines = (path / name).read_text(encoding="utf-8").splitlines()
    record = json.loads(lines[0])
    record["payload"] = base64.b64encode(b"changed").decode("ascii")
    lines[0] = json.dumps(record)
    (path / name).write_text("\n".join(lines) + "\n", encoding="utf-8")
    with pytest.raises(TapeError):
        Tape.load(path)


def test_tampered_manifest_header_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "manifest"
    make_segmented(path, [b"one"])
    data = manifest(path)
    data["program"] = "other:Program"
    (path / MANIFEST_NAME).write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(TapeError, match="header hash"):
        Tape.load(path)


def test_missing_segment_and_manifest_are_rejected(tmp_path: Path) -> None:
    path = tmp_path / "missing"
    make_segmented(path, [b"one"])
    (path / segment_names(path)[0]).unlink()
    with pytest.raises(TapeError, match="missing"):
        Tape.load(path)

    empty = tmp_path / "not-a-tape"
    empty.mkdir()
    with pytest.raises(TapeError, match="manifest"):
        Tape.load(empty)


def test_tampered_blob_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "blob"
    payload = b"same" * 100
    make_segmented(path, [payload, payload])
    blob = next((path / "blobs").iterdir())
    blob.write_bytes(b"not the original bytes")
    with pytest.raises(TapeError, match="digest"):
        Tape.load(path)


def test_reserved_blob_member_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "reserved"
    with (
        pytest.raises(TapeError, match="reserved"),
        TapeWriter(path, program="p", stream=None, segment=True) as writer,
    ):
        writer.event(0, "custom", {"$blob": "0" * 64})


def test_gc_keeps_incident_segments_and_deletes_the_rest(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "tape"
    with TapeWriter(
        path, program="p", segment=True, compression="none", max_segment_records=2
    ) as writer:
        for index in range(6):
            writer.append(index, f"payload-{index}".encode())
    names = segment_names(path)
    assert len(names) == 3
    incident = tmp_path / "incident.json"
    incident.write_text(
        json.dumps({"tape": str(path), "segments": [names[1]]}), encoding="utf-8"
    )

    assert main(["tape", "gc", str(path), "--keep", str(incident)]) == 0
    output = capsys.readouterr().out
    assert f"keep: {names[1]}" in output
    assert f"delete: {names[0]}" in output
    assert f"delete: {names[2]}" in output
    assert (path / names[1]).exists()
    assert not (path / names[0]).exists()
    assert not (path / names[2]).exists()
    data = manifest(path)
    gc = data["gc"]
    assert isinstance(gc, dict)
    assert gc["kept"] == [names[1]]
    assert gc["deleted"] == [names[0], names[2]]
    with pytest.raises(TapeError, match="gc-deleted"):
        Tape.load(path)


def test_gc_dry_run_deletes_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "tape"
    with TapeWriter(
        path, program="p", segment=True, compression="none", max_segment_records=1
    ) as writer:
        writer.append(0, b"one")
        writer.append(1, b"two")
    names = segment_names(path)
    incident = tmp_path / "incident.json"
    incident.write_text(json.dumps({"segments": [names[0]]}), encoding="utf-8")
    assert main(["tape", "gc", str(path), "--keep", str(incident), "--dry-run"]) == 0
    output = capsys.readouterr().out
    assert "would delete:" in output
    assert all((path / name).exists() for name in names)


def test_gc_refuses_to_delete_when_a_reference_is_unresolvable(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "tape"
    with TapeWriter(
        path, program="p", segment=True, compression="none", max_segment_records=1
    ) as writer:
        writer.append(0, b"one")
        writer.append(1, b"two")
    names = segment_names(path)
    incident = tmp_path / "incident.json"
    incident.write_text(
        json.dumps({"segments": ["segment-99999.jsonl"]}), encoding="utf-8"
    )
    assert main(["tape", "gc", str(path), "--keep", str(incident)]) == 2
    assert "unknown segment" in capsys.readouterr().err
    assert all((path / name).exists() for name in names)


def test_gc_refuses_another_tapes_incident(tmp_path: Path) -> None:
    path = tmp_path / "tape"
    with TapeWriter(path, program="p", segment=True, compression="none") as writer:
        writer.append(0, b"one")
    incident = tmp_path / "incident.json"
    incident.write_text(
        json.dumps({"tape": str(tmp_path / "other-tape"), "segments": [0]}),
        encoding="utf-8",
    )
    with pytest.raises(TapeGCError, match="different tape"):
        gc_tape(path, [incident])


def test_gc_accepts_a_plain_incident_timestamp_window(tmp_path: Path) -> None:
    path = tmp_path / "tape"
    with TapeWriter(
        path, program="p", segment=True, compression="none", max_segment_records=2
    ) as writer:
        for index in range(6):
            writer.append(index, f"p{index}".encode())
    names = segment_names(path)
    incident = tmp_path / "incident.jsonl"
    incident.write_text(
        json.dumps(
            {"partition": 0, "offset": 0, "key": "k", "value": 1, "ts_ns": 3}
        )
        + "\n",
        encoding="utf-8",
    )
    result = gc_tape(path, [incident], dry_run=True)
    assert result.kept == (names[1],)
    assert result.deleted == (names[0], names[2])


def test_gc_removes_unreferenced_blobs(tmp_path: Path) -> None:
    path = tmp_path / "tape"
    deleted_payload = b"only-in-deleted-segment" * 20
    kept_payload = b"kept-segment-payload" * 20
    with TapeWriter(
        path, program="p", segment=True, compression="none", max_segment_records=1
    ) as writer:
        writer.append(0, deleted_payload)
        writer.append(1, kept_payload)
    names = segment_names(path)
    incident = tmp_path / "incident.json"
    incident.write_text(json.dumps({"segments": [names[1]]}), encoding="utf-8")
    deleted_blob = path / "blobs" / sha256(deleted_payload).hexdigest()
    kept_blob = path / "blobs" / sha256(kept_payload).hexdigest()
    assert deleted_blob.exists() and kept_blob.exists()
    result = gc_tape(path, [incident])
    assert result.deleted_blobs == (deleted_blob.name,)
    assert not deleted_blob.exists()
    assert kept_blob.exists()


def test_gc_can_run_twice_without_deleting_kept_segments(tmp_path: Path) -> None:
    path = tmp_path / "tape"
    with TapeWriter(
        path, program="p", segment=True, compression="none", max_segment_records=1
    ) as writer:
        for index in range(3):
            writer.append(index, f"p{index}".encode())
    names = segment_names(path)
    incident = tmp_path / "incident.json"
    incident.write_text(json.dumps({"segments": [names[1]]}), encoding="utf-8")
    first = gc_tape(path, [incident])
    assert first.deleted == (names[0], names[2])
    second = gc_tape(path, [incident])
    assert second.kept == (names[1],)
    assert second.deleted == ()
    assert (path / names[1]).exists()


def test_gc_accepts_positional_incidents(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "tape"
    with TapeWriter(
        path, program="p", segment=True, compression="none", max_segment_records=1
    ) as writer:
        writer.append(0, b"one")
        writer.append(1, b"two")
    names = segment_names(path)
    incident = tmp_path / "incident.json"
    incident.write_text(json.dumps({"segments": [names[0]]}), encoding="utf-8")
    assert main(["tape", "gc", str(path), str(incident)]) == 0
    assert f"keep: {names[0]}" in capsys.readouterr().out
    assert not (path / names[1]).exists()


def test_gc_with_no_incidents_deletes_every_segment(tmp_path: Path) -> None:
    path = tmp_path / "tape"
    with TapeWriter(path, program="p", segment=True, compression="none") as writer:
        writer.append(0, b"one")
    names = segment_names(path)
    result = gc_tape(path, [])
    assert result.kept == ()
    assert result.deleted == (names[0],)
    assert not (path / names[0]).exists()
