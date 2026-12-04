"""Versioned, hash-chained recording tapes.

A tape is the durable result of recording a real pipeline run: the ordered,
timed deliveries the pipeline received from outside. Replaying a tape
reconstructs the run deterministically inside the simulator.

The file is JSONL with three record types:

- one ``header`` line naming the program, projector, stream and metadata;
- zero or more ``delivery`` lines carrying base64 payloads and relative times;
- one ``end`` line with the record count and final hash.

Every line is folded into a SHA-256 chain seeded with
``sha256(b"simharness-tape-v1")``, so truncation, reordering and edits are
detected by :meth:`Tape.load`.
"""

from __future__ import annotations

import base64
import binascii
import json
import os
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from types import TracebackType
from typing import Any, TypeGuard

from simharness.trace import canonical_json

TAPE_FORMAT = "simharness-tape-v1"
TAPE_VERSION = 1
TAPE_GENESIS = sha256(b"simharness-tape-v1").digest()
_HEX_LENGTH = 64


class TapeError(ValueError):
    """Raised when a tape is malformed, truncated or fails its hash chain."""


def _hash_record(previous: bytes, record: dict[str, Any]) -> bytes:
    return sha256(previous + canonical_json(record).encode("ascii")).digest()


def _is_int(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _check_meta(value: object) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise TapeError("tape meta must be an object with string keys")

    def walk(item: object) -> None:
        if isinstance(item, float):
            raise TapeError("tape meta must not contain floats")
        if isinstance(item, dict):
            if not all(isinstance(key, str) for key in item):
                raise TapeError("tape meta objects need string keys")
            for nested in item.values():
                walk(nested)
        elif isinstance(item, list):
            for nested in item:
                walk(nested)

    walk(value)
    return {key: item for key, item in value.items()}


@dataclass(frozen=True)
class TapeDelivery:
    """One recorded delivery from an external stream."""

    seq: int
    t_ns: int
    stream: str
    payload: bytes


@dataclass(frozen=True)
class Tape:
    """A validated recording."""

    program: str
    projector: str | None
    stream: str
    meta: dict[str, Any]
    deliveries: tuple[TapeDelivery, ...]
    hash: str

    @property
    def duration_ns(self) -> int:
        """Relative time of the last delivery."""
        return self.deliveries[-1].t_ns if self.deliveries else 0

    @classmethod
    def load(cls, path: str | Path) -> Tape:
        """Read and fully validate a tape file."""
        text = Path(path).read_text(encoding="utf-8")
        lines = text.splitlines()
        if not lines:
            raise TapeError("tape is empty")
        header = _decode_object(lines[0], 1)
        header_type = header.get("type")
        if header_type != "header":
            raise TapeError("tape must start with a header record")
        if header.get("format") != TAPE_FORMAT:
            raise TapeError(f"unsupported tape format: {header.get('format')!r}")
        version = header.get("version")
        if version != TAPE_VERSION:
            raise TapeError(f"unsupported tape version: {version!r}")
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
        saved_header_hash = _take_hash(header, 1)
        running = _hash_record(TAPE_GENESIS, header)
        if running.hex() != saved_header_hash:
            raise TapeError("tape header hash mismatch")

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
                if end_seen:
                    raise TapeError(f"tape line {line_number}: duplicate end record")
                count = record.get("records")
                duration = record.get("duration_ns")
                if not _is_int(count) or count != len(deliveries):
                    raise TapeError(f"tape line {line_number}: wrong record count")
                expected_duration = deliveries[-1].t_ns if deliveries else 0
                if not _is_int(duration) or duration != expected_duration:
                    raise TapeError(f"tape line {line_number}: wrong duration")
                if saved_hash != running.hex():
                    raise TapeError(f"tape line {line_number}: hash mismatch")
                if line_number != len(lines):
                    raise TapeError("tape has records after the end marker")
                end_seen = True
                continue
            raise TapeError(f"tape line {line_number}: unknown record type {kind!r}")

        if not end_seen:
            raise TapeError("tape is truncated (missing end record)")
        return cls(
            program=program,
            projector=projector,
            stream=stream,
            meta=meta,
            deliveries=tuple(deliveries),
            hash=running.hex(),
        )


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

    The file stays invalid until :meth:`close` writes the end record. If the
    recording aborts, the partial file fails validation instead of silently
    looking complete.
    """

    def __init__(
        self,
        path: str | Path,
        *,
        program: str,
        stream: str = "batches",
        projector: str | None = None,
        meta: dict[str, Any] | None = None,
    ) -> None:
        if not isinstance(program, str) or not program:
            raise ValueError("program must be a non-empty str")
        if not isinstance(stream, str) or not stream:
            raise ValueError("stream must be a non-empty str")
        if projector is not None and (not isinstance(projector, str) or not projector):
            raise ValueError("projector must be a non-empty str or None")
        self.program = program
        self.projector = projector
        self.stream = stream
        self.meta = _check_meta(meta)
        self._path = Path(path)
        self._file = self._path.open("w", encoding="utf-8", newline="\n")
        header: dict[str, Any] = {
            "type": "header",
            "format": TAPE_FORMAT,
            "version": TAPE_VERSION,
            "program": program,
            "projector": projector,
            "stream": stream,
            "meta": self.meta,
        }
        self._hash = _hash_record(TAPE_GENESIS, header)
        header["hash"] = self._hash.hex()
        self._write_line(header)
        self._seq = 0
        self._last_t = 0
        self._closed = False

    def __enter__(self) -> TapeWriter:
        return self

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
        """Append one delivery. Times are relative and must not decrease."""
        if self._closed:
            raise RuntimeError("tape writer is closed")
        if not _is_int(t_ns) or t_ns < 0:
            raise ValueError("t_ns must be a non-negative int")
        if t_ns < self._last_t:
            raise ValueError("t_ns must not decrease")
        if not isinstance(payload, bytes):
            raise TypeError("payload must be bytes")
        record: dict[str, Any] = {
            "type": "delivery",
            "seq": self._seq,
            "t_ns": t_ns,
            "stream": self.stream,
            "payload": base64.b64encode(payload).decode("ascii"),
        }
        self._hash = _hash_record(self._hash, record)
        record["hash"] = self._hash.hex()
        self._write_line(record)
        delivery = TapeDelivery(
            seq=self._seq, t_ns=t_ns, stream=self.stream, payload=payload
        )
        self._seq += 1
        self._last_t = t_ns
        return delivery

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
        self._write_line(end)
        self._file.flush()
        os.fsync(self._file.fileno())
        self._file.close()
        self._closed = True
        return self._hash.hex()

    def abort(self) -> None:
        """Close a partial tape without an end record so it cannot validate."""
        if self._closed:
            return
        self._file.flush()
        self._file.close()
        self._closed = True

    def _write_line(self, record: dict[str, Any]) -> None:
        self._file.write(canonical_json(record) + "\n")
        self._file.flush()
