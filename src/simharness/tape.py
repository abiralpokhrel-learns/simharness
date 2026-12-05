"""Versioned, hash-chained recording tapes.

A tape is the durable result of recording a real pipeline run. Two formats are
supported:

- **v1 delivery tapes** record timed payload deliveries for the ported consumer
  replay path;
- **v2 interaction tapes** record typed events (polls, commits, rebalances,
  produce acks, errors) for shadow recording of real clients.

Both are JSONL with a header, records, and an end marker, all folded into a
SHA-256 chain seeded with ``sha256(b"simharness-tape-v1")``. Truncation,
reordering and edits are detected by :meth:`Tape.load`.
"""

from __future__ import annotations

import base64
import binascii
import json
import os
from collections.abc import Sequence
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Any, TextIO, TypeGuard

from simharness.trace import canonical_json

if TYPE_CHECKING:
    from simharness.segments import SegmentWriter

TAPE_FORMAT = "simharness-tape-v1"
TAPE_VERSION = 1
TAPE_FORMAT_V2 = "simharness-tape-v2"
TAPE_VERSION_V2 = 2
TAPE_GENESIS = sha256(b"simharness-tape-v1").digest()
DEFAULT_SEGMENT_RECORDS = 10_000
DEFAULT_SEGMENT_BYTES = 64 * 1024 * 1024
_HEX_LENGTH = 64


class TapeError(ValueError):
    """Raised when a tape is malformed, truncated or fails its hash chain."""


def _hash_record(previous: bytes, record: dict[str, Any]) -> bytes:
    return sha256(previous + canonical_json(record).encode("ascii")).digest()


def _is_int(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _check_json(value: object, label: str) -> dict[str, Any]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise TapeError(f"tape {label} must be an object with string keys")

    def walk(item: object) -> None:
        if isinstance(item, float):
            raise TapeError(f"tape {label} must not contain floats")
        if isinstance(item, dict):
            if not all(isinstance(key, str) for key in item):
                raise TapeError(f"tape {label} objects need string keys")
            for nested in item.values():
                walk(nested)
        elif isinstance(item, list):
            for nested in item:
                walk(nested)

    walk(value)
    return {key: item for key, item in value.items()}


def _check_meta(value: object) -> dict[str, Any]:
    if value is None:
        return {}
    return _check_json(value, "meta")


def _check_nondeterminism(value: object) -> tuple[str, ...]:
    if value is None:
        return ()
    if not isinstance(value, list) or not all(
        isinstance(item, str) and item for item in value
    ):
        raise TapeError("tape nondeterminism must be a list of non-empty strings")
    if len(set(value)) != len(value):
        raise TapeError("tape nondeterminism entries must be unique")
    return tuple(value)


@dataclass(frozen=True)
class TapeDelivery:
    """One recorded delivery from an external stream."""

    seq: int
    t_ns: int
    stream: str
    payload: bytes


@dataclass(frozen=True)
class TapeEvent:
    """One recorded client interaction event."""

    seq: int
    t_ns: int
    op: str
    data: dict[str, Any]


@dataclass(frozen=True)
class Tape:
    """A validated recording."""

    version: int
    program: str
    projector: str | None
    stream: str | None
    meta: dict[str, Any]
    deliveries: tuple[TapeDelivery, ...]
    events: tuple[TapeEvent, ...]
    config: dict[str, Any]
    nondeterminism: tuple[str, ...]
    hash: str

    @property
    def duration_ns(self) -> int:
        """Relative time of the last recorded record."""
        times = [delivery.t_ns for delivery in self.deliveries]
        times.extend(event.t_ns for event in self.events)
        return max(times) if times else 0

    @classmethod
    def load(cls, path: str | Path) -> Tape:
        """Read and fully validate a single-file or segmented tape."""
        target = Path(path)
        if target.is_dir():
            from simharness.segments import load_segmented

            return load_segmented(target)
        text = target.read_text(encoding="utf-8")
        lines = text.splitlines()
        if not lines:
            raise TapeError("tape is empty")
        header = _decode_object(lines[0], 1)
        if header.get("type") != "header":
            raise TapeError("tape must start with a header record")
        format_name = header.get("format")
        if format_name == TAPE_FORMAT:
            return _load_v1(header, lines)
        if format_name == TAPE_FORMAT_V2:
            return _load_v2(header, lines)
        raise TapeError(f"unsupported tape format: {format_name!r}")


def _open_header(header: dict[str, Any], expected_version: int) -> bytes:
    version = header.get("version")
    if version != expected_version:
        raise TapeError(f"unsupported tape version: {version!r}")
    saved_hash = _take_hash(header, 1)
    running = _hash_record(TAPE_GENESIS, header)
    if running.hex() != saved_hash:
        raise TapeError("tape header hash mismatch")
    return running


def _load_v1(header: dict[str, Any], lines: list[str]) -> Tape:
    running = _open_header(header, TAPE_VERSION)
    program = header.get("program")
    projector = header.get("projector")
    stream = header.get("stream")
    if not isinstance(program, str) or not program:
        raise TapeError("tape header program must be a non-empty str")
    if projector is not None and (not isinstance(projector, str) or not projector):
        raise TapeError("tape header projector must be a non-empty str or null")
    if not isinstance(stream, str) or not stream:
        raise TapeError("tape header stream must be a non-empty str")
    meta = _check_meta(header.get("meta", {}))

    deliveries: list[TapeDelivery] = []
    end_seen = False
    for line_number, line in enumerate(lines[1:], start=2):
        if not line.strip():
            raise TapeError(f"tape line {line_number}: blank line")
        record = _decode_object(line, line_number)
        kind = record.get("type")
        saved_hash = _take_hash(record, line_number)
        if kind == "delivery":
            if end_seen:
                raise TapeError(f"tape line {line_number}: delivery after end")
            seq_value = record.get("seq")
            t_value = record.get("t_ns")
            record_stream = record.get("stream")
            if not _is_int(seq_value) or seq_value != len(deliveries):
                raise TapeError(f"tape line {line_number}: bad sequence number")
            if not _is_int(t_value):
                raise TapeError(f"tape line {line_number}: t_ns must be an int")
            if t_value < 0:
                raise TapeError(f"tape line {line_number}: t_ns must be non-negative")
            if deliveries and t_value < deliveries[-1].t_ns:
                raise TapeError(f"tape line {line_number}: timestamps must not decrease")
            if record_stream != stream:
                raise TapeError(f"tape line {line_number}: unexpected stream")
            payload = _decode_payload(record.get("payload"), line_number)
            running = _hash_record(running, record)
            if running.hex() != saved_hash:
                raise TapeError(f"tape line {line_number}: hash mismatch")
            deliveries.append(
                TapeDelivery(
                    seq=seq_value,
                    t_ns=t_value,
                    stream=stream,
                    payload=payload,
                )
            )
            continue
        if kind == "end":
            _check_end(record, saved_hash, running, len(deliveries), line_number, len(lines))
            expected_duration = deliveries[-1].t_ns if deliveries else 0
            duration = record.get("duration_ns")
            if not _is_int(duration) or duration != expected_duration:
                raise TapeError(f"tape line {line_number}: wrong duration")
            end_seen = True
            continue
        raise TapeError(f"tape line {line_number}: unknown record type {kind!r}")

    if not end_seen:
        raise TapeError("tape is truncated (missing end record)")
    return Tape(
        version=TAPE_VERSION,
        program=program,
        projector=projector,
        stream=stream,
        meta=meta,
        deliveries=tuple(deliveries),
        events=(),
        config={},
        nondeterminism=(),
        hash=running.hex(),
    )


def _load_v2(header: dict[str, Any], lines: list[str]) -> Tape:
    running = _open_header(header, TAPE_VERSION_V2)
    program = header.get("program")
    projector = header.get("projector")
    if not isinstance(program, str) or not program:
        raise TapeError("tape header program must be a non-empty str")
    if projector is not None and (not isinstance(projector, str) or not projector):
        raise TapeError("tape header projector must be a non-empty str or null")
    meta = _check_meta(header.get("meta", {}))
    config = _check_json(header.get("config", {}), "config")
    nondeterminism = _check_nondeterminism(header.get("nondeterminism"))

    events: list[TapeEvent] = []
    end_seen = False
    for line_number, line in enumerate(lines[1:], start=2):
        if not line.strip():
            raise TapeError(f"tape line {line_number}: blank line")
        record = _decode_object(line, line_number)
        kind = record.get("type")
        saved_hash = _take_hash(record, line_number)
        if kind == "event":
            if end_seen:
                raise TapeError(f"tape line {line_number}: event after end")
            seq_value = record.get("seq")
            t_value = record.get("t_ns")
            op = record.get("op")
            data = record.get("data")
            if not _is_int(seq_value) or seq_value != len(events):
                raise TapeError(f"tape line {line_number}: bad sequence number")
            if not _is_int(t_value) or t_value < 0:
                raise TapeError(f"tape line {line_number}: t_ns must be non-negative")
            if events and t_value < events[-1].t_ns:
                raise TapeError(f"tape line {line_number}: timestamps must not decrease")
            if not isinstance(op, str) or not op:
                raise TapeError(f"tape line {line_number}: op must be a non-empty str")
            checked_data = _check_json(data, "event data")
            running = _hash_record(running, record)
            if running.hex() != saved_hash:
                raise TapeError(f"tape line {line_number}: hash mismatch")
            events.append(
                TapeEvent(seq=seq_value, t_ns=t_value, op=op, data=checked_data)
            )
            continue
        if kind == "end":
            _check_end(record, saved_hash, running, len(events), line_number, len(lines))
            expected_duration = events[-1].t_ns if events else 0
            duration = record.get("duration_ns")
            if not _is_int(duration) or duration != expected_duration:
                raise TapeError(f"tape line {line_number}: wrong duration")
            end_seen = True
            continue
        raise TapeError(f"tape line {line_number}: unknown record type {kind!r}")

    if not end_seen:
        raise TapeError("tape is truncated (missing end record)")
    return Tape(
        version=TAPE_VERSION_V2,
        program=program,
        projector=projector,
        stream=None,
        meta=meta,
        deliveries=(),
        events=tuple(events),
        config=config,
        nondeterminism=nondeterminism,
        hash=running.hex(),
    )


def _check_end(
    record: dict[str, Any],
    saved_hash: str,
    running: bytes,
    count: int,
    line_number: int,
    total_lines: int,
) -> None:
    recorded_count = record.get("records")
    if not _is_int(recorded_count) or recorded_count != count:
        raise TapeError(f"tape line {line_number}: wrong record count")
    if saved_hash != running.hex():
        raise TapeError(f"tape line {line_number}: hash mismatch")
    if line_number != total_lines:
        raise TapeError("tape has records after the end marker")


def _decode_object(line: str, line_number: int) -> dict[str, Any]:
    try:
        decoded: object = json.loads(line)
    except json.JSONDecodeError as exc:
        raise TapeError(f"tape line {line_number}: invalid JSON: {exc.msg}") from exc
    if not isinstance(decoded, dict) or not all(isinstance(key, str) for key in decoded):
        raise TapeError(f"tape line {line_number}: record must be a JSON object")
    return {key: value for key, value in decoded.items()}


def _take_hash(record: dict[str, Any], line_number: int) -> str:
    saved = record.pop("hash", None)
    if not isinstance(saved, str) or len(saved) != _HEX_LENGTH:
        raise TapeError(f"tape line {line_number}: missing or invalid hash")
    try:
        bytes.fromhex(saved)
    except ValueError as exc:
        raise TapeError(f"tape line {line_number}: invalid hash") from exc
    return saved


def _decode_payload(value: object, line_number: int) -> bytes:
    if not isinstance(value, str):
        raise TapeError(f"tape line {line_number}: payload must be a base64 str")
    try:
        return base64.b64decode(value.encode("ascii"), validate=True)
    except (binascii.Error, UnicodeEncodeError) as exc:
        raise TapeError(f"tape line {line_number}: invalid base64 payload") from exc


class TapeWriter:
    """Stream a recording to disk with a running hash chain.

    Pass ``stream`` for a v1 delivery tape, or ``stream=None`` for a v2 event
    tape. The file stays invalid until :meth:`close` writes the end record; an
    aborted recording has no end marker and fails validation.

    By default a small tape is written as one JSONL file and a tape that grows
    past 10,000 records or 64 MB of payload is converted to a segmented tape
    directory.  ``segment=True`` forces the segmented form and ``segment=False``
    keeps the single-file form regardless of size.
    """

    def __init__(
        self,
        path: str | Path,
        *,
        program: str,
        stream: str | None = "batches",
        projector: str | None = None,
        meta: dict[str, Any] | None = None,
        config: dict[str, Any] | None = None,
        nondeterminism: Sequence[str] = (),
        segment: bool | None = None,
        max_segment_records: int = DEFAULT_SEGMENT_RECORDS,
        max_segment_bytes: int = DEFAULT_SEGMENT_BYTES,
        compression: str = "auto",
        dedup: bool = True,
    ) -> None:
        if not isinstance(program, str) or not program:
            raise ValueError("program must be a non-empty str")
        if projector is not None and (not isinstance(projector, str) or not projector):
            raise ValueError("projector must be a non-empty str or None")
        if stream is not None:
            if not isinstance(stream, str) or not stream:
                raise ValueError("stream must be a non-empty str or None")
            if config is not None or nondeterminism:
                raise ValueError("config and nondeterminism require stream=None")
        if not isinstance(segment, bool | None):
            raise ValueError("segment must be True, False or None")
        if (
            isinstance(max_segment_records, bool)
            or not isinstance(max_segment_records, int)
            or max_segment_records <= 0
        ):
            raise ValueError("max_segment_records must be a positive int")
        if (
            isinstance(max_segment_bytes, bool)
            or not isinstance(max_segment_bytes, int)
            or max_segment_bytes <= 0
        ):
            raise ValueError("max_segment_bytes must be a positive int")
        if compression not in {"auto", "zstd", "zlib", "none"}:
            raise ValueError("compression must be auto, zstd, zlib or none")
        if not isinstance(dedup, bool):
            raise ValueError("dedup must be a bool")
        self.program = program
        self.projector = projector
        self.stream = stream
        self.meta = _check_meta(meta)
        self.config = _check_json(config, "config") if config is not None else {}
        if isinstance(nondeterminism, str):
            raise ValueError("nondeterminism must be a sequence of strings")
        self.nondeterminism = _check_nondeterminism(list(nondeterminism))
        self._path = Path(path)
        self._event_mode = stream is None
        header: dict[str, Any] = {
            "type": "header",
            "format": TAPE_FORMAT_V2 if self._event_mode else TAPE_FORMAT,
            "version": TAPE_VERSION_V2 if self._event_mode else TAPE_VERSION,
            "program": program,
            "projector": projector,
        }
        if self._event_mode:
            header["meta"] = self.meta
            header["config"] = self.config
            header["nondeterminism"] = list(self.nondeterminism)
        else:
            header["stream"] = stream
            header["meta"] = self.meta
        self._header = header
        self._hash = _hash_record(TAPE_GENESIS, header)
        self._header_hash = self._hash.hex()
        self._segment_mode = segment
        self._max_segment_records = max_segment_records
        self._max_segment_bytes = max_segment_bytes
        self._compression = compression
        self._dedup = dedup
        self._segmented: SegmentWriter | None = None
        self._file: TextIO | None = None
        self._records = 0
        self._payload_bytes = 0
        if segment is True:
            self._start_segmented()
        else:
            self._file = self._path.open("w", encoding="utf-8", newline="\n")
            header_with_hash = dict(header)
            header_with_hash["hash"] = self._hash.hex()
            self._write_line(header_with_hash)
        self._seq = 0
        self._last_t = 0
        self._closed = False

    def __enter__(self) -> TapeWriter:
        return self

    @property
    def path(self) -> Path:
        """The tape path this writer is streaming to (file or directory)."""
        return self._path

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if self._closed:
            return
        if exc_type is None:
            self.close()
        else:
            self.abort()

    def append(self, t_ns: int, payload: bytes) -> TapeDelivery:
        """Append one delivery to a v1 tape."""
        if self._event_mode:
            raise RuntimeError("append() is only available on delivery tapes")
        if not isinstance(payload, bytes):
            raise TypeError("payload must be bytes")
        assert self.stream is not None
        record: dict[str, Any] = {
            "type": "delivery",
            "seq": self._seq,
            "t_ns": self._check_time(t_ns),
            "stream": self.stream,
            "payload": base64.b64encode(payload).decode("ascii"),
        }
        self._hash = _hash_record(self._hash, record)
        record["hash"] = self._hash.hex()
        self._emit(record, len(payload))
        delivery = TapeDelivery(
            seq=self._seq,
            t_ns=self._last_t,
            stream=self.stream,
            payload=payload,
        )
        self._seq += 1
        return delivery

    def event(self, t_ns: int, op: str, data: dict[str, Any]) -> TapeEvent:
        """Append one interaction event to a v2 tape."""
        if not self._event_mode:
            raise RuntimeError("event() is only available on event tapes")
        if not isinstance(op, str) or not op:
            raise ValueError("op must be a non-empty str")
        checked = _check_json(data, "event data")
        record: dict[str, Any] = {
            "type": "event",
            "seq": self._seq,
            "t_ns": self._check_time(t_ns),
            "op": op,
            "data": checked,
        }
        self._hash = _hash_record(self._hash, record)
        record["hash"] = self._hash.hex()
        self._emit(record, _event_payload_bytes(checked))
        event = TapeEvent(seq=self._seq, t_ns=self._last_t, op=op, data=checked)
        self._seq += 1
        return event

    def close(self) -> str:
        """Write the end record, fsync, and return the final tape hash."""
        if self._closed:
            return self._hash.hex()
        end: dict[str, Any] = {
            "type": "end",
            "records": self._seq,
            "duration_ns": self._last_t,
            "hash": self._hash.hex(),
        }
        if self._segmented is not None:
            self._segmented.add_end(end)
            self._segmented.finish(
                records=self._records,
                duration_ns=self._last_t,
                tape_hash=self._hash.hex(),
            )
        else:
            assert self._file is not None
            self._write_line(end)
            self._file.flush()
            os.fsync(self._file.fileno())
            self._file.close()
            self._file = None
        self._closed = True
        return self._hash.hex()

    def abort(self) -> None:
        """Close a partial tape without an end record so it cannot validate."""
        if self._closed:
            return
        if self._segmented is not None:
            self._segmented.abort()
            self._segmented = None
        elif self._file is not None:
            self._file.flush()
            self._file.close()
            self._file = None
        self._closed = True

    def _check_time(self, t_ns: int) -> int:
        if self._closed:
            raise RuntimeError("tape writer is closed")
        if not _is_int(t_ns) or t_ns < 0:
            raise ValueError("t_ns must be a non-negative int")
        if t_ns < self._last_t:
            raise ValueError("t_ns must not decrease")
        self._last_t = t_ns
        return t_ns

    def _emit(self, record: dict[str, Any], payload_bytes: int) -> None:
        if self._segmented is not None:
            self._segmented.add(record, payload_bytes)
        else:
            assert self._file is not None
            self._write_line(record)
        self._records += 1
        self._payload_bytes += payload_bytes
        if (
            self._segmented is None
            and self._segment_mode is not False
            and (
                self._records > self._max_segment_records
                or self._payload_bytes > self._max_segment_bytes
            )
        ):
            self._switch_to_segmented()

    def _switch_to_segmented(self) -> None:
        assert self._file is not None
        self._file.flush()
        self._file.close()
        self._file = None
        text = self._path.read_text(encoding="utf-8")
        backup = self._path.with_name(f".{self._path.name}.pre-segment")
        os.replace(self._path, backup)
        self._start_segmented()
        assert self._segmented is not None
        for line_number, line in enumerate(text.splitlines()[1:], start=2):
            if not line.strip():
                raise TapeError("tape has a blank line")
            record = _decode_object(line, line_number)
            self._segmented.add(record, _record_payload_bytes(record, self._event_mode))
        # A failed conversion leaves this backup next to the partial directory.
        backup.unlink(missing_ok=True)

    def _start_segmented(self) -> None:
        from simharness.segments import SegmentWriter

        self._segmented = SegmentWriter(
            self._path,
            header=self._header,
            header_hash=self._header_hash,
            tape_version=TAPE_VERSION_V2 if self._event_mode else TAPE_VERSION,
            max_records=self._max_segment_records,
            max_bytes=self._max_segment_bytes,
            compression=self._compression,
            dedup=self._dedup,
        )

    def _write_line(self, record: dict[str, Any]) -> None:
        assert self._file is not None
        self._file.write(canonical_json(record) + "\n")
        self._file.flush()


def _event_payload_bytes(data: dict[str, Any]) -> int:
    return len(canonical_json(data).encode("ascii"))


def _record_payload_bytes(record: dict[str, Any], event_mode: bool) -> int:
    if event_mode:
        data = record.get("data")
        if isinstance(data, dict):
            return _event_payload_bytes(data)
        return 0
    payload = record.get("payload")
    if not isinstance(payload, str):
        return 0
    try:
        return len(base64.b64decode(payload.encode("ascii"), validate=True))
    except (binascii.Error, UnicodeEncodeError):
        return 0
