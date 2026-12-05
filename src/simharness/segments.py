"""Segmented, deduplicated and compressed recording tapes.

A segmented tape is a directory with a ``manifest.json`` and numbered segment
files.  Segments hold the same canonical JSON records as a single-file tape; the
manifest carries the header fields, the segment index and the overall tape hash.
Payload bytes that repeat are stored once in a content-addressed ``blobs/``
directory and referenced by SHA-256.  Segment files are compressed with zstd
when ``zstandard`` is installed, otherwise with zlib, and can fall back to no
compression.

The logical hash chain is *not* changed by segmentation, dedup or compression:
every record hash is computed over the logical record exactly as a single-file
writer would emit it.  A segmented tape therefore has the same hash as the
single-file tape with the same deliveries or events.
"""

from __future__ import annotations

import base64
import binascii
import importlib
import json
import os
import zlib
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Any, Literal, cast

from simharness.tape import (
    DEFAULT_SEGMENT_BYTES,
    DEFAULT_SEGMENT_RECORDS,
    TAPE_FORMAT,
    TAPE_FORMAT_V2,
    TAPE_GENESIS,
    TAPE_VERSION,
    TAPE_VERSION_V2,
    Tape,
    TapeError,
    _decode_object,
    _hash_record,
    _is_int,
    _load_v1,
    _load_v2,
)
from simharness.trace import canonical_json

__all__ = [
    "DEFAULT_SEGMENT_BYTES",
    "DEFAULT_SEGMENT_RECORDS",
    "MANIFEST_NAME",
    "SEGMENT_FORMAT",
    "SEGMENT_VERSION",
    "GCResult",
    "SegmentWriter",
    "TapeGCError",
    "choose_compression",
    "gc_tape",
    "load_segmented",
    "read_manifest",
]

MANIFEST_NAME = "manifest.json"
BLOB_DIRECTORY = "blobs"
SEGMENT_FORMAT = "simharness-tape-segmented-v1"
SEGMENT_VERSION = 1

Compression = Literal["auto", "zstd", "zlib", "none"]
StoredCompression = Literal["zstd", "zlib", "none"]
_COMPRESSION_CHOICES = frozenset({"auto", "zstd", "zlib", "none"})
_BLOB_KEY = "$blob"
_BLOB_POSITION_KEYS = frozenset({"payload", "value", "key", "__bytes__"})
_MIN_GENERIC_BLOB_BYTES = 16
_HEX_DIGITS = frozenset("0123456789abcdef")
_EXTENSIONS: dict[str, str] = {"zstd": ".zst", "zlib": ".zlib", "none": ""}


class TapeGCError(ValueError):
    """Raised when a tape gc request cannot be resolved safely."""


# ---------------------------------------------------------------------------
# Compression


def _zstandard() -> Any | None:
    try:
        return importlib.import_module("zstandard")
    except ImportError:
        return None


def choose_compression(preference: str) -> StoredCompression:
    """Resolve ``auto``/``zstd``/``zlib``/``none`` to a concrete codec."""
    if preference not in _COMPRESSION_CHOICES:
        raise ValueError(
            f"compression must be one of {', '.join(sorted(_COMPRESSION_CHOICES))}"
        )
    if preference in {"auto", "zstd"}:
        return "zstd" if _zstandard() is not None else "zlib"
    return cast(StoredCompression, preference)


def _compress(data: bytes, codec: str) -> bytes:
    if codec == "zstd":
        module = _zstandard()
        if module is None:
            raise TapeError("zstd compression requested but zstandard is not installed")
        return cast(bytes, module.ZstdCompressor(level=3).compress(data))
    if codec == "zlib":
        return zlib.compress(data, 6)
    if codec == "none":
        return data
    raise TapeError(f"unsupported tape compression: {codec!r}")


def _decompress(data: bytes, codec: str) -> bytes:
    if codec == "zstd":
        module = _zstandard()
        if module is None:
            raise TapeError(
                "tape segment is zstd-compressed; install the optional dependency: "
                'pip install "simharness[zstd]"'
            )
        try:
            return cast(bytes, module.ZstdDecompressor().decompress(data))
        except Exception as exc:
            raise TapeError(f"tape segment is not valid zstd data: {exc}") from exc
    if codec == "zlib":
        try:
            return zlib.decompress(data)
        except zlib.error as exc:
            raise TapeError(f"tape segment is not valid zlib data: {exc}") from exc
    if codec == "none":
        return data
    raise TapeError(f"unsupported tape compression: {codec!r}")


def _codec_for(manifest: Mapping[str, Any], segment: Mapping[str, Any]) -> str:
    codec = segment.get("compression", manifest.get("compression", "none"))
    if codec not in _EXTENSIONS:
        raise TapeError(f"unsupported tape compression: {codec!r}")
    return cast(str, codec)


def _extension(codec: str) -> str:
    try:
        return _EXTENSIONS[codec]
    except KeyError as exc:
        raise TapeError(f"unsupported tape compression: {codec!r}") from exc


# ---------------------------------------------------------------------------
# Content-addressed payload references


def _canonical_base64(value: str) -> bytes | None:
    """Decode a canonical base64 string, or return ``None`` if it is not one."""
    try:
        raw = base64.b64decode(value.encode("ascii"), validate=True)
    except (binascii.Error, UnicodeEncodeError):
        return None
    if base64.b64encode(raw).decode("ascii") != value:
        return None
    return raw


def _blob_ref(digest: str) -> dict[str, Any]:
    return {_BLOB_KEY: digest}


def _encode_blobs(
    value: object,
    store: Callable[[bytes], str],
    *,
    key: str | None = None,
    header_value: bool = False,
) -> object:
    """Replace payload strings with content-addressed references.

    ``$blob`` is a reserved member name in segmented records.  A logical record
    that contains it is rejected rather than silently misread on load.
    """
    if isinstance(value, dict):
        if _BLOB_KEY in value:
            raise TapeError(
                f"tape record data uses reserved member {_BLOB_KEY!r}"
            )
        encoded: dict[str, Any] = {}
        for name, item in value.items():
            encoded[name] = _encode_blobs(item, store, key=name)
        return encoded
    if isinstance(value, list):
        encoded_list: list[Any] = []
        for index, item in enumerate(value):
            is_header_value = header_value or (
                key == "headers"
                and len(value) == 2
                and index == 1
                and isinstance(value[0], str)
                and isinstance(item, str)
            )
            encoded_list.append(
                _encode_blobs(item, store, key=key, header_value=is_header_value)
            )
        return encoded_list
    if not isinstance(value, str) or key == "hash":
        return value
    raw = _canonical_base64(value)
    if raw is None:
        return value
    if key in _BLOB_POSITION_KEYS or header_value or len(raw) >= _MIN_GENERIC_BLOB_BYTES:
        return _blob_ref(store(raw))
    return value


def _decode_blobs(
    value: object,
    blobs_dir: Path,
    cache: dict[str, bytes],
) -> object:
    if isinstance(value, dict):
        if set(value) == {_BLOB_KEY}:
            digest = value[_BLOB_KEY]
            if not isinstance(digest, str) or not _is_digest(digest):
                raise TapeError("tape blob reference must be a 64-character hex digest")
            raw = _read_blob(digest, blobs_dir, cache)
            return base64.b64encode(raw).decode("ascii")
        if _BLOB_KEY in value:
            raise TapeError(f"tape record data uses reserved member {_BLOB_KEY!r}")
        return {
            name: _decode_blobs(item, blobs_dir, cache)
            for name, item in value.items()
        }
    if isinstance(value, list):
        return [_decode_blobs(item, blobs_dir, cache) for item in value]
    return value


def _read_blob(digest: str, blobs_dir: Path, cache: dict[str, bytes]) -> bytes:
    cached = cache.get(digest)
    if cached is not None:
        return cached
    path = blobs_dir / digest
    try:
        raw = path.read_bytes()
    except FileNotFoundError as exc:
        raise TapeError(f"tape blob {digest} is missing") from exc
    if sha256(raw).hexdigest() != digest:
        raise TapeError(f"tape blob {digest} does not match its digest")
    cache[digest] = raw
    return raw


def _blob_digests(value: object) -> Iterable[str]:
    if isinstance(value, dict):
        if _BLOB_KEY in value:
            digest = value[_BLOB_KEY]
            if set(value) != {_BLOB_KEY} or not isinstance(digest, str) or not _is_digest(
                digest
            ):
                raise TapeGCError("tape segment has a malformed blob reference")
            yield digest
            return
        for item in value.values():
            yield from _blob_digests(item)
    elif isinstance(value, list):
        for item in value:
            yield from _blob_digests(item)


# ---------------------------------------------------------------------------
# Segment writing


def _is_digest(value: str) -> bool:
    return len(value) == 64 and all(character in _HEX_DIGITS for character in value)


def _atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def _fsync_directory(directory: Path) -> None:
    if os.name == "nt":
        # Windows cannot open a directory to fsync it; the file fsyncs above
        # are the durability guarantee there.
        return
    descriptor = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


class SegmentWriter:
    """Write a segmented tape directory, one segment at a time."""

    def __init__(
        self,
        directory: Path,
        *,
        header: Mapping[str, Any],
        header_hash: str,
        tape_version: int,
        max_records: int,
        max_bytes: int,
        compression: str,
        dedup: bool,
    ) -> None:
        if max_records <= 0:
            raise ValueError("max_segment_records must be positive")
        if max_bytes <= 0:
            raise ValueError("max_segment_bytes must be positive")
        if directory.exists():
            if directory.is_dir():
                raise ValueError(f"tape path already exists as a directory: {directory}")
            directory.unlink()
        directory.mkdir(parents=True)
        self.directory = directory
        self._header = dict(header)
        self._header_hash = header_hash
        self._tape_version = tape_version
        self._max_records = max_records
        self._max_bytes = max_bytes
        self._codec = choose_compression(compression)
        self._dedup = dedup
        self._blobs_dir = directory / BLOB_DIRECTORY
        self._blob_hashes: set[str] = set()
        self._segments: list[dict[str, Any]] = []
        self._buffer = bytearray()
        self._records = 0
        self._total_records = 0
        self._payload_bytes = 0
        self._first_seq: int | None = None
        self._last_seq: int | None = None
        self._first_t: int | None = None
        self._last_t: int | None = None
        self._final_hash: str | None = None
        self._index = 0

    @property
    def compression(self) -> str:
        return self._codec

    def add(self, record: Mapping[str, Any], payload_bytes: int) -> None:
        if self._records and (
            self._records >= self._max_records
            or self._payload_bytes + payload_bytes > self._max_bytes
        ):
            self._finish_segment()
        if self._records == 0:
            self._first_seq = None
            self._last_seq = None
            self._first_t = None
            self._last_t = None
            self._final_hash = None
        encoded = (
            _encode_blobs(record, self._store_blob) if self._dedup else dict(record)
        )
        line = canonical_json(encoded) + "\n"
        self._buffer.extend(line.encode("ascii"))
        seq = record.get("seq")
        t_ns = record.get("t_ns")
        if not _is_int(seq) or not _is_int(t_ns):
            raise TapeError("tape record must have int seq and t_ns fields")
        if self._first_seq is None:
            self._first_seq = seq
            self._first_t = t_ns
        self._last_seq = seq
        self._last_t = t_ns
        saved_hash = record.get("hash")
        if not isinstance(saved_hash, str):
            raise TapeError("tape record must have a hash")
        self._final_hash = saved_hash
        self._records += 1
        self._total_records += 1
        self._payload_bytes += payload_bytes

    def add_end(self, end: Mapping[str, Any]) -> None:
        line = canonical_json(dict(end)) + "\n"
        self._buffer.extend(line.encode("ascii"))
        saved_hash = end.get("hash")
        if not isinstance(saved_hash, str):
            raise TapeError("tape end record must have a hash")
        self._final_hash = saved_hash
        self._finish_segment()

    def finish(self, *, records: int, duration_ns: int, tape_hash: str) -> None:
        if records != self._total_records:
            raise TapeError("segmented tape record count does not match its writer")
        if self._final_hash is None:
            raise TapeError("segmented tape has no final segment")
        manifest: dict[str, Any] = {
            "type": "manifest",
            "format": SEGMENT_FORMAT,
            "version": SEGMENT_VERSION,
            "tape_format": (
                TAPE_FORMAT if self._tape_version == TAPE_VERSION else TAPE_FORMAT_V2
            ),
            "tape_version": self._tape_version,
            "program": self._header.get("program"),
            "projector": self._header.get("projector"),
            "stream": self._header.get("stream"),
            "meta": self._header.get("meta", {}),
            "header_hash": self._header_hash,
            "compression": self._codec,
            "dedup": self._dedup,
            "segments": self._segments,
            "records": records,
            "duration_ns": duration_ns,
            "tape_hash": tape_hash,
        }
        if self._tape_version == TAPE_VERSION_V2:
            manifest["config"] = self._header.get("config", {})
            manifest["nondeterminism"] = self._header.get("nondeterminism", [])
        _atomic_write(
            self.directory / MANIFEST_NAME,
            (canonical_json(manifest) + "\n").encode("utf-8"),
        )
        if self._blobs_dir.is_dir():
            _fsync_directory(self._blobs_dir)
        _fsync_directory(self.directory)

    def abort(self) -> None:
        """Leave the partial directory without a manifest so it cannot load."""
        self._buffer.clear()

    def _store_blob(self, raw: bytes) -> str:
        digest = sha256(raw).hexdigest()
        if digest not in self._blob_hashes:
            _atomic_write(self._blobs_dir / digest, raw)
            self._blob_hashes.add(digest)
        return digest

    def _finish_segment(self) -> None:
        data = bytes(self._buffer)
        codec = self._codec
        try:
            compressed = _compress(data, codec)
        except TapeError:
            if codec == "zstd":
                try:
                    codec = "zlib"
                    compressed = _compress(data, codec)
                except TapeError:
                    codec = "none"
                    compressed = data
            elif codec == "zlib":
                codec = "none"
                compressed = data
            else:
                raise

        filename = f"segment-{self._index:05d}.jsonl{_extension(codec)}"
        _atomic_write(self.directory / filename, compressed)
        self._segments.append(
            {
                "file": filename,
                "records": self._records,
                "first_seq": self._first_seq,
                "last_seq": self._last_seq,
                "first_t_ns": self._first_t,
                "last_t_ns": self._last_t,
                "final_hash": self._final_hash,
                "payload_bytes": self._payload_bytes,
                "uncompressed_bytes": len(data),
                "compressed_bytes": len(compressed),
                "compression": codec,
            }
        )
        self._buffer.clear()
        self._records = 0
        self._payload_bytes = 0
        self._index += 1


# ---------------------------------------------------------------------------
# Manifest reading and tape loading


def read_manifest(tape_dir: Path) -> dict[str, Any]:
    """Read and structurally validate a segmented tape manifest."""
    path = tape_dir / MANIFEST_NAME
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        raise TapeError(
            f"segmented tape is missing {MANIFEST_NAME}: {tape_dir}"
        ) from exc
    try:
        decoded: object = json.loads(text)
    except json.JSONDecodeError as exc:
        raise TapeError(f"tape manifest is not valid JSON: {exc.msg}") from exc
    if not isinstance(decoded, dict) or not all(
        isinstance(key, str) for key in decoded
    ):
        raise TapeError("tape manifest must be a JSON object")
    manifest = cast(dict[str, Any], decoded)
    if manifest.get("format") != SEGMENT_FORMAT:
        raise TapeError(f"unsupported segmented tape format: {manifest.get('format')!r}")
    if manifest.get("version") != SEGMENT_VERSION:
        raise TapeError(f"unsupported segmented tape version: {manifest.get('version')!r}")
    compression = manifest.get("compression")
    if compression not in _EXTENSIONS:
        raise TapeError(f"tape manifest has invalid compression: {compression!r}")
    header_hash = manifest.get("header_hash")
    if not isinstance(header_hash, str) or not _is_digest(header_hash):
        raise TapeError("tape manifest header_hash must be a 64-character hex digest")
    segments = manifest.get("segments")
    if not isinstance(segments, list) or not segments:
        raise TapeError("tape manifest must list at least one segment")
    seen: set[str] = set()
    for index, segment in enumerate(segments):
        if not isinstance(segment, dict):
            raise TapeError(f"tape manifest segment {index} must be an object")
        filename = segment.get("file")
        if not isinstance(filename, str) or not filename:
            raise TapeError(f"tape manifest segment {index} needs a file")
        if Path(filename).name != filename or filename in {".", ".."}:
            raise TapeError(f"tape manifest segment file is not a safe name: {filename!r}")
        if filename in seen:
            raise TapeError(f"tape manifest lists segment {filename!r} twice")
        seen.add(filename)
        count = segment.get("records")
        if not _is_int(count) or count < 0:
            raise TapeError(f"tape manifest segment {filename!r} has bad records")
        final_hash = segment.get("final_hash")
        if not isinstance(final_hash, str) or not _is_digest(final_hash):
            raise TapeError(f"tape manifest segment {filename!r} has bad final_hash")
        codec = segment.get("compression", compression)
        if codec not in _EXTENSIONS:
            raise TapeError(f"tape manifest segment {filename!r} has bad compression")
    records = manifest.get("records")
    if not _is_int(records) or records < 0:
        raise TapeError("tape manifest records must be a non-negative int")
    duration = manifest.get("duration_ns")
    if not _is_int(duration) or duration < 0:
        raise TapeError("tape manifest duration_ns must be a non-negative int")
    tape_hash = manifest.get("tape_hash")
    if not isinstance(tape_hash, str) or not _is_digest(tape_hash):
        raise TapeError("tape manifest tape_hash must be a 64-character hex digest")
    return manifest


def _header_from_manifest(manifest: Mapping[str, Any]) -> tuple[dict[str, Any], str]:
    tape_format = manifest.get("tape_format")
    version = manifest.get("tape_version")
    if tape_format == TAPE_FORMAT and version == TAPE_VERSION:
        header: dict[str, Any] = {
            "type": "header",
            "format": TAPE_FORMAT,
            "version": TAPE_VERSION,
            "program": manifest.get("program"),
            "projector": manifest.get("projector"),
            "stream": manifest.get("stream"),
            "meta": manifest.get("meta", {}),
        }
    elif tape_format == TAPE_FORMAT_V2 and version == TAPE_VERSION_V2:
        header = {
            "type": "header",
            "format": TAPE_FORMAT_V2,
            "version": TAPE_VERSION_V2,
            "program": manifest.get("program"),
            "projector": manifest.get("projector"),
            "meta": manifest.get("meta", {}),
            "config": manifest.get("config", {}),
            "nondeterminism": manifest.get("nondeterminism", []),
        }
    else:
        raise TapeError(
            f"unsupported manifest tape format/version: {tape_format!r}/{version!r}"
        )
    saved = manifest["header_hash"]
    if _hash_record(TAPE_GENESIS, header).hex() != saved:
        raise TapeError("tape header hash mismatch")
    return header, saved


def _deleted_segments(manifest: Mapping[str, Any]) -> list[str]:
    gc = manifest.get("gc")
    if not isinstance(gc, dict):
        return []
    deleted = gc.get("deleted", [])
    if not isinstance(deleted, list) or not all(isinstance(item, str) for item in deleted):
        raise TapeError("tape manifest gc.deleted must be a list of segment names")
    return list(deleted)


def load_segmented(tape_dir: Path) -> Tape:
    """Load and fully validate a segmented tape directory."""
    manifest = read_manifest(tape_dir)
    header, header_hash = _header_from_manifest(manifest)
    deleted = _deleted_segments(manifest)
    if deleted:
        raise TapeError(
            "tape has gc-deleted segments and cannot be loaded as a whole: "
            + ", ".join(deleted)
        )

    segments = cast(list[dict[str, Any]], manifest["segments"])
    body_lines: list[str] = []
    blob_cache: dict[str, bytes] = {}
    total_records = 0
    end_count = 0
    line_number = 1
    for segment_index, segment in enumerate(segments):
        filename = cast(str, segment["file"])
        path = tape_dir / filename
        try:
            raw = path.read_bytes()
        except FileNotFoundError as exc:
            raise TapeError(f"tape segment {filename!r} is missing") from exc
        codec = _codec_for(manifest, segment)
        text = _decompress(raw, codec).decode("utf-8")
        lines = text.splitlines()
        if not lines:
            raise TapeError(f"tape segment {filename!r} is empty")
        data_records = 0
        first_seq: int | None = None
        last_seq: int | None = None
        first_t: int | None = None
        last_t: int | None = None
        last_hash: str | None = None
        for line in lines:
            line_number += 1
            if not line.strip():
                raise TapeError(f"tape line {line_number}: blank line")
            stored = _decode_object(line, line_number)
            resolved = _decode_blobs(stored, tape_dir / BLOB_DIRECTORY, blob_cache)
            if not isinstance(resolved, dict):
                raise TapeError(f"tape line {line_number}: record must be a JSON object")
            record = cast(dict[str, Any], resolved)
            saved_hash = record.get("hash")
            if not isinstance(saved_hash, str):
                raise TapeError(f"tape line {line_number}: missing or invalid hash")
            last_hash = saved_hash
            body_lines.append(canonical_json(record))
            kind = record.get("type")
            if kind == "end":
                end_count += 1
                if segment_index != len(segments) - 1:
                    raise TapeError("tape end marker is not in the last segment")
                continue
            seq = record.get("seq")
            t_ns = record.get("t_ns")
            if not _is_int(seq) or not _is_int(t_ns):
                raise TapeError(f"tape line {line_number}: bad seq or t_ns")
            if first_seq is None:
                first_seq = seq
                first_t = t_ns
            last_seq = seq
            last_t = t_ns
            data_records += 1
        if end_count and segment_index != len(segments) - 1:
            raise TapeError("tape end marker is not in the last segment")
        if segment.get("records") != data_records:
            raise TapeError(
                f"tape segment {filename!r} record count does not match the manifest"
            )
        if segment.get("first_seq") != first_seq:
            raise TapeError(f"tape segment {filename!r} first_seq does not match")
        if segment.get("last_seq") != last_seq:
            raise TapeError(f"tape segment {filename!r} last_seq does not match")
        if segment.get("first_t_ns") != first_t:
            raise TapeError(f"tape segment {filename!r} first_t_ns does not match")
        if segment.get("last_t_ns") != last_t:
            raise TapeError(f"tape segment {filename!r} last_t_ns does not match")
        if last_hash != segment["final_hash"]:
            raise TapeError(f"tape segment {filename!r} final hash does not match")
        total_records += data_records
    if end_count != 1:
        raise TapeError("tape must contain exactly one end record")

    header_with_hash = dict(header)
    header_with_hash["hash"] = header_hash
    lines = [canonical_json(header_with_hash), *body_lines]
    if header["format"] == TAPE_FORMAT:
        tape = _load_v1(dict(header_with_hash), lines)
    else:
        tape = _load_v2(dict(header_with_hash), lines)
    if total_records != manifest["records"]:
        raise TapeError("tape record count does not match the manifest")
    if tape.hash != manifest["tape_hash"]:
        raise TapeError("tape hash does not match the manifest")
    if tape.duration_ns != manifest["duration_ns"]:
        raise TapeError("tape duration does not match the manifest")
    count = len(tape.deliveries) + len(tape.events)
    if count != manifest["records"]:
        raise TapeError("tape records do not match the manifest")
    return tape


# ---------------------------------------------------------------------------
# Garbage collection


@dataclass(frozen=True)
class GCResult:
    """What a tape gc run kept and removed."""

    kept: tuple[str, ...]
    deleted: tuple[str, ...]
    deleted_blobs: tuple[str, ...]
    dry_run: bool

    def report(self) -> list[str]:
        lines: list[str] = []
        prefix = "would " if self.dry_run else ""
        for name in self.kept:
            lines.append(f"{prefix}keep: {name}")
        for name in self.deleted:
            lines.append(f"{prefix}delete: {name}")
        for digest in self.deleted_blobs:
            lines.append(f"{prefix}delete blob: {digest}")
        if self.dry_run:
            lines.append(
                f"tape gc: would keep {len(self.kept)} segment(s), "
                f"would delete {len(self.deleted)} segment(s) and "
                f"{len(self.deleted_blobs)} blob(s)"
            )
        else:
            lines.append(
                f"tape gc: kept {len(self.kept)} segment(s), "
                f"deleted {len(self.deleted)} segment(s) and "
                f"{len(self.deleted_blobs)} blob(s)"
            )
        return lines


def gc_tape(
    tape_dir: str | Path,
    incidents: Sequence[str | Path],
    *,
    dry_run: bool = False,
) -> GCResult:
    """Delete segments that no incident references.

    Every incident is resolved before anything is removed.  If any reference is
    missing, points at another tape, or names a deleted segment, no files are
    touched and :class:`TapeGCError` is raised.
    """
    directory = Path(tape_dir)
    if not directory.is_dir():
        raise TapeGCError(f"tape directory does not exist: {directory}")
    manifest = read_manifest(directory)
    _header_from_manifest(manifest)
    segments = cast(list[dict[str, Any]], manifest["segments"])
    by_file = {cast(str, segment["file"]): segment for segment in segments}
    already_deleted = set(_deleted_segments(manifest))

    needed: set[str] = set()
    incident_paths: list[str] = []
    for incident in incidents:
        path = Path(incident)
        needed.update(
            _resolve_incident(path, manifest, directory, by_file, already_deleted)
        )
        incident_paths.append(path.as_posix())

    existing = [name for name in by_file if name not in already_deleted]
    missing = [name for name in existing if not (directory / name).is_file()]
    if missing:
        raise TapeGCError(
            "tape segment(s) are already missing: " + ", ".join(missing)
        )
    kept = [name for name in existing if name in needed]
    deleted = [name for name in existing if name not in needed]
    kept_segments = [by_file[name] for name in kept]

    referenced_blobs: set[str] = set()
    for segment in kept_segments:
        referenced_blobs.update(
            _segment_blob_digests(directory, manifest, segment)
        )
    blob_dir = directory / BLOB_DIRECTORY
    blob_files = sorted(
        path.name
        for path in blob_dir.iterdir()
        if path.is_file() and _is_digest(path.name)
    ) if blob_dir.is_dir() else []
    for digest in sorted(referenced_blobs):
        if not (blob_dir / digest).exists():
            raise TapeGCError(f"kept segment references missing blob {digest}")
    orphan_blobs = [name for name in blob_files if name not in referenced_blobs]

    if not dry_run:
        for name in deleted:
            try:
                (directory / name).unlink()
            except FileNotFoundError as exc:
                raise TapeGCError(f"tape segment {name!r} is already missing") from exc
        for name in orphan_blobs:
            (blob_dir / name).unlink(missing_ok=True)
        if deleted:
            gc = manifest.get("gc")
            if not isinstance(gc, dict):
                gc = {}
            previous = gc.get("deleted", [])
            previous_list = previous if isinstance(previous, list) else []
            manifest["gc"] = {
                "deleted": sorted({*previous_list, *deleted}),
                "kept": kept,
                "incidents": incident_paths,
            }
            _atomic_write(
                directory / MANIFEST_NAME,
                (canonical_json(manifest) + "\n").encode("utf-8"),
            )
            _fsync_directory(directory)

    return GCResult(
        kept=tuple(kept),
        deleted=tuple(deleted),
        deleted_blobs=tuple(orphan_blobs),
        dry_run=dry_run,
    )


def _segment_blob_digests(
    directory: Path,
    manifest: Mapping[str, Any],
    segment: Mapping[str, Any],
) -> set[str]:
    filename = cast(str, segment["file"])
    path = directory / filename
    try:
        raw = path.read_bytes()
    except FileNotFoundError as exc:
        raise TapeGCError(f"tape segment {filename!r} is missing") from exc
    codec = _codec_for(manifest, segment)
    text = _decompress(raw, codec).decode("utf-8")
    digests: set[str] = set()
    for line in text.splitlines():
        if not line.strip():
            raise TapeGCError(f"tape segment {filename!r} has a blank line")
        try:
            decoded: object = json.loads(line)
        except json.JSONDecodeError as exc:
            raise TapeGCError(
                f"tape segment {filename!r} has invalid JSON: {exc.msg}"
            ) from exc
        digests.update(_blob_digests(decoded))
    return digests


def _resolve_incident(
    path: Path,
    manifest: Mapping[str, Any],
    tape_dir: Path,
    by_file: Mapping[str, Mapping[str, Any]],
    already_deleted: set[str],
) -> set[str]:
    if not path.exists():
        raise TapeGCError(f"incident reference does not exist: {path}")
    source = path
    if path.is_dir():
        for name in ("tape-segments.json", "segments.json", MANIFEST_NAME):
            candidate = path / name
            if candidate.exists():
                source = candidate
                break
        else:
            raise TapeGCError(
                f"incident directory has no tape-segments.json or segments.json: {path}"
            )
    try:
        text = source.read_text(encoding="utf-8")
    except OSError as exc:
        raise TapeGCError(f"cannot read incident reference {source}: {exc}") from exc
    objects = _incident_objects(text, source)

    refs: list[object] = []
    times: list[int] = []
    for item in objects:
        _check_incident_tape(item, source, manifest, tape_dir)
        if "segments" in item:
            value = item["segments"]
            if not isinstance(value, list) or not value:
                raise TapeGCError(
                    f"incident {source}: segments must be a non-empty list"
                )
            refs.extend(value)
        elif "segment" in item:
            refs.append(item["segment"])
        if "ts_ns" in item:
            ts_ns = item["ts_ns"]
            if not _is_int(ts_ns) or ts_ns < 0:
                raise TapeGCError(
                    f"incident {source}: ts_ns must be a non-negative int"
                )
            times.append(ts_ns)
        if not {"segments", "segment", "ts_ns"} & set(item):
            raise TapeGCError(
                f"incident {source}: no segment or ts_ns reference"
            )

    resolved: set[str] = set()
    for ref in refs:
        name = _resolve_ref(ref, by_file, source)
        if name in already_deleted:
            raise TapeGCError(
                f"incident {source} references already deleted segment {name!r}"
            )
        resolved.add(name)
    if times:
        resolved.update(
            _segments_for_times(times, by_file, source, already_deleted)
        )
    if not resolved:
        raise TapeGCError(f"incident {source} does not resolve to any segment")
    return resolved


def _incident_objects(text: str, source: Path) -> list[dict[str, Any]]:
    try:
        decoded: object = json.loads(text)
    except json.JSONDecodeError:
        objects: list[object] = []
        for line_number, line in enumerate(text.splitlines(), start=1):
            if not line.strip():
                raise TapeGCError(
                    f"incident {source}: blank line {line_number}"
                ) from None
            try:
                objects.append(json.loads(line))
            except json.JSONDecodeError as exc:
                raise TapeGCError(
                    f"incident {source}: invalid JSON on line {line_number}: {exc.msg}"
                ) from exc
    else:
        objects = decoded if isinstance(decoded, list) else [decoded]
    if not objects:
        raise TapeGCError(f"incident {source} is empty")
    result: list[dict[str, Any]] = []
    for item in objects:
        if isinstance(item, str):
            result.append({"segment": item})
            continue
        if not isinstance(item, dict) or not all(
            isinstance(key, str) for key in item
        ):
            raise TapeGCError(
                f"incident {source}: entries must be JSON objects or segment names"
            )
        result.append(cast(dict[str, Any], item))
    return result


def _check_incident_tape(
    item: Mapping[str, Any],
    source: Path,
    manifest: Mapping[str, Any],
    tape_dir: Path,
) -> None:
    reference = item.get("tape")
    if reference is None:
        return
    if not isinstance(reference, str) or not reference:
        raise TapeGCError(f"incident {source}: tape must be a non-empty str")
    if reference in {manifest.get("tape_hash"), manifest.get("header_hash")}:
        return
    candidate = Path(reference)
    candidates = [candidate]
    if not candidate.is_absolute():
        candidates.extend([source.parent / candidate, Path.cwd() / candidate])
    expected = tape_dir.resolve()
    if not any(item.resolve() == expected for item in candidates):
        raise TapeGCError(
            f"incident {source} references a different tape: {reference!r}"
        )


def _resolve_ref(
    ref: object,
    by_file: Mapping[str, Mapping[str, Any]],
    source: Path,
) -> str:
    names = list(by_file)
    if isinstance(ref, int) and not isinstance(ref, bool):
        if 0 <= ref < len(names):
            return names[ref]
        raise TapeGCError(f"incident {source} references unknown segment index {ref}")
    candidates: list[str] = []
    if isinstance(ref, str):
        candidates = [ref]
    elif isinstance(ref, dict):
        for key in ("file", "segment", "index", "final_hash", "sha256"):
            value = ref.get(key)
            if value is not None:
                return _resolve_ref(value, by_file, source)
        raise TapeGCError(f"incident {source} has an invalid segment reference")
    else:
        raise TapeGCError(
            f"incident {source} has an invalid segment reference: {ref!r}"
        )
    for value in candidates:
        for name in names:
            if value == name or Path(value).name == name:
                return name
        for name, segment in by_file.items():
            if value == segment.get("final_hash"):
                return name
        for candidate_name in by_file:
            if value == candidate_name.split(".", 1)[0]:
                return candidate_name
        if value.isdigit():
            index = int(value)
            if 0 <= index < len(names):
                return names[index]
        # Accept a zero-padded segment number, e.g. ``00012``.
        if value.startswith("segment-") and value.removeprefix("segment-").isdigit():
            index = int(value.removeprefix("segment-"))
            if 0 <= index < len(names):
                return names[index]
    raise TapeGCError(f"incident {source} references unknown segment {ref!r}")


def _segments_for_times(
    times: Sequence[int],
    by_file: Mapping[str, Mapping[str, Any]],
    source: Path,
    already_deleted: set[str],
) -> set[str]:
    low = min(times)
    high = max(times)
    names = list(by_file)
    matching: list[int] = []
    for index, segment in enumerate(by_file.values()):
        first = segment.get("first_t_ns")
        last = segment.get("last_t_ns")
        if not _is_int(first) or not _is_int(last):
            continue
        if first <= high and last >= low:
            matching.append(index)
    if not matching:
        raise TapeGCError(
            f"incident {source}: ts_ns range {low}..{high} matches no segment"
        )
    selected: set[str] = set()
    for index in range(min(matching), max(matching) + 1):
        name = names[index]
        if name in already_deleted:
            raise TapeGCError(
                f"incident {source} needs already deleted segment {name!r}"
            )
        selected.add(name)
    return selected
