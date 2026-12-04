"""Pure data model and wire codec for the consumer_sink reference pipeline."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any, TypedDict

from simharness.trace import canonical_json
from simharness.verify import row_checksum

PARTITIONS = 4
DEFAULT_ROWS = 500
DEFAULT_BATCH_SIZE = 10
KEYS = 37


class SourceRow(TypedDict):
    """One input row as produced by the source."""

    key: str
    value: int
    partition: int
    offset: int


class SinkRow(TypedDict):
    """One transformed row as stored by the sink."""

    partition: int
    offset: int
    key: str
    value: int
    checksum: int


def _require_int(value: object, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{field} must be an int")
    return value


def make_source_rows(count: int = DEFAULT_ROWS, partitions: int = PARTITIONS) -> list[SourceRow]:
    """Build the fixed input rows: unique keys repeat across partitions and offsets."""
    if isinstance(count, bool) or not isinstance(count, int) or count < 0:
        raise ValueError("count must be a non-negative int")
    if isinstance(partitions, bool) or not isinstance(partitions, int) or partitions <= 0:
        raise ValueError("partitions must be a positive int")
    rows: list[SourceRow] = []
    for index in range(count):
        rows.append(
            SourceRow(
                key=f"k{index % KEYS}",
                value=index,
                partition=index % partitions,
                offset=index // partitions,
            )
        )
    return rows


def transform_row(row: SourceRow) -> SinkRow:
    """Apply the reference transform and add a checksum over the transformed value."""
    transformed = row["value"] * 2 + 1
    return SinkRow(
        partition=row["partition"],
        offset=row["offset"],
        key=row["key"],
        value=transformed,
        checksum=row_checksum(transformed),
    )


def source_row_from(value: object) -> SourceRow:
    """Validate one decoded JSON value and return a source row."""
    if not isinstance(value, dict):
        raise ValueError("source row must be a JSON object")
    key = value.get("key")
    if not isinstance(key, str):
        raise ValueError("source row key must be a str")
    partition = _require_int(value.get("partition"), "source row partition")
    offset = _require_int(value.get("offset"), "source row offset")
    row_value = _require_int(value.get("value"), "source row value")
    return SourceRow(key=key, value=row_value, partition=partition, offset=offset)


def sink_row_from(value: object) -> SinkRow:
    """Validate one decoded JSON value and return a sink row."""
    if not isinstance(value, dict):
        raise ValueError("sink row must be a JSON object")
    key = value.get("key")
    if not isinstance(key, str):
        raise ValueError("sink row key must be a str")
    partition = _require_int(value.get("partition"), "sink row partition")
    offset = _require_int(value.get("offset"), "sink row offset")
    row_value = _require_int(value.get("value"), "sink row value")
    checksum = _require_int(value.get("checksum"), "sink row checksum")
    return SinkRow(
        partition=partition,
        offset=offset,
        key=key,
        value=row_value,
        checksum=checksum,
    )


def parse_source_rows(value: object) -> list[SourceRow]:
    """Validate a decoded JSON list of source rows."""
    if not isinstance(value, list):
        raise ValueError("rows must be a JSON list")
    return [source_row_from(item) for item in value]


def parse_sink_rows(value: object) -> list[SinkRow]:
    """Validate a decoded JSON list of sink rows."""
    if not isinstance(value, list):
        raise ValueError("rows must be a JSON list")
    return [sink_row_from(item) for item in value]


def encode_message(message: Mapping[str, Any]) -> bytes:
    """Encode a protocol message canonically."""
    return canonical_json(dict(message)).encode("utf-8")


def decode_message(payload: bytes) -> dict[str, Any]:
    """Decode one protocol message, rejecting non-object payloads."""
    if not isinstance(payload, bytes):
        raise TypeError("payload must be bytes")
    decoded: object = json.loads(payload)
    if not isinstance(decoded, dict) or not all(isinstance(key, str) for key in decoded):
        raise ValueError("message must be a JSON object with string keys")
    return {key: value for key, value in decoded.items()}
