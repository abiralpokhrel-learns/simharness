"""JSONL incident import with validation.

An incident file is JSONL: one object per line with ``partition`` (int), ``offset``
(int), ``key`` (str), ``value`` (int) and ``ts_ns`` (int). Rows are sorted by
``(partition, offset)`` so the producer sees the source order, while ``ts_ns`` keeps
the original relative timing.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from simharness.trace import canonical_json

INCIDENT_FIELDS = ("partition", "offset", "key", "value", "ts_ns")


class IncidentError(ValueError):
    """Raised when an incident file is empty, malformed or has invalid rows."""


@dataclass(frozen=True)
class IncidentRow:
    """One validated incident row."""

    partition: int
    offset: int
    key: str
    value: int
    ts_ns: int

    def to_json(self) -> dict[str, Any]:
        """Return the row as a JSON-compatible dict."""
        return {
            "partition": self.partition,
            "offset": self.offset,
            "key": self.key,
            "value": self.value,
            "ts_ns": self.ts_ns,
        }


def _int_field(value: object, field: str, line_number: int, *, non_negative: bool) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise IncidentError(f"incident line {line_number}: {field} must be an int")
    if non_negative and value < 0:
        raise IncidentError(f"incident line {line_number}: {field} must be non-negative")
    return value


def _row_from(value: object, line_number: int) -> IncidentRow:
    if not isinstance(value, dict):
        raise IncidentError(f"incident line {line_number}: row must be a JSON object")
    missing = [field for field in INCIDENT_FIELDS if field not in value]
    if missing:
        raise IncidentError(f"incident line {line_number}: missing field {missing[0]!r}")
    extra = sorted(set(value) - set(INCIDENT_FIELDS))
    if extra:
        raise IncidentError(f"incident line {line_number}: unknown field {extra[0]!r}")
    key = value["key"]
    if not isinstance(key, str):
        raise IncidentError(f"incident line {line_number}: key must be a str")
    return IncidentRow(
        partition=_int_field(value["partition"], "partition", line_number, non_negative=True),
        offset=_int_field(value["offset"], "offset", line_number, non_negative=True),
        key=key,
        value=_int_field(value["value"], "value", line_number, non_negative=False),
        ts_ns=_int_field(value["ts_ns"], "ts_ns", line_number, non_negative=True),
    )


def parse_incident(text: str) -> list[IncidentRow]:
    """Validate incident JSONL text and return rows sorted by ``(partition, offset)``."""
    rows: list[IncidentRow] = []
    first_seen: dict[tuple[int, int], int] = {}
    for line_number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            raise IncidentError(f"incident line {line_number}: blank line")
        try:
            decoded: object = json.loads(line)
        except json.JSONDecodeError as exc:
            raise IncidentError(
                f"incident line {line_number}: invalid JSON: {exc.msg}"
            ) from exc
        row = _row_from(decoded, line_number)
        key = (row.partition, row.offset)
        if key in first_seen:
            raise IncidentError(
                f"incident line {line_number}: duplicate partition/offset {key} "
                f"(first seen on line {first_seen[key]})"
            )
        first_seen[key] = line_number
        rows.append(row)
    if not rows:
        raise IncidentError("incident file is empty")
    return sorted(rows, key=lambda row: (row.partition, row.offset))


def load_incident(path: str | Path) -> list[IncidentRow]:
    """Read and validate an incident JSONL file."""
    return parse_incident(Path(path).read_text(encoding="utf-8"))


def write_incident(path: str | Path, rows: Sequence[IncidentRow]) -> Path:
    """Write rows as canonical JSONL sorted by ``(partition, offset)``."""
    ordered = sorted(rows, key=lambda row: (row.partition, row.offset))
    text = "".join(canonical_json(row.to_json()) + "\n" for row in ordered)
    target = Path(path)
    target.write_text(text, encoding="utf-8")
    return target
