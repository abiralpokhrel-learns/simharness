"""Durable journal models for the broker log and the sink row store."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

from consumer_sink.model import SinkRow, SourceRow, parse_sink_rows, source_row_from
from simharness.trace import canonical_json

STORE_MODES = frozenset({"upsert", "append"})


def _decode_entries(data: bytes) -> list[dict[str, Any]]:
    """Decode journal lines, skipping blank or corrupt records."""
    entries: list[dict[str, Any]] = []
    for line in data.splitlines():
        if not line.strip():
            continue
        try:
            decoded: object = json.loads(line)
        except (ValueError, UnicodeDecodeError):
            continue
        if isinstance(decoded, dict) and all(isinstance(key, str) for key in decoded):
            entries.append({key: value for key, value in decoded.items()})
    return entries


def _int_field(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("journal field must be an int")
    return value


def _entry_bytes(entry: dict[str, Any]) -> bytes:
    return canonical_json(entry).encode("utf-8") + b"\n"


@dataclass
class BrokerStore:
    """Partitioned log plus committed offsets, durable in one journal."""

    log: dict[tuple[int, int], SourceRow] = field(default_factory=dict)
    committed: dict[int, int] = field(default_factory=dict)
    history: list[dict[str, int]] = field(default_factory=list)

    def produce(self, row: SourceRow) -> bool:
        """Append a row once. Returns True when the row was new."""
        key = (row["partition"], row["offset"])
        if key in self.log:
            return False
        self.log[key] = row.copy()
        return True

    def commit(self, partition: int, offset: int) -> bool:
        """Advance one partition's committed offset. Returns True on progress."""
        previous = self.committed.get(partition, -1)
        if offset <= previous:
            return False
        self.committed[partition] = offset
        self.history.append({"partition": partition, "offset": offset})
        return True

    def rows_after_committed(self, limit: int) -> list[SourceRow]:
        """Return up to ``limit`` rows not yet covered by a commit."""
        rows: list[SourceRow] = []
        for (partition, offset), row in self.log.items():
            if offset > self.committed.get(partition, -1):
                rows.append(row.copy())
                if len(rows) == limit:
                    break
        return rows

    def complete(self, total_rows: int) -> bool:
        """Whether every expected row has reached the durable log."""
        return len(self.log) >= total_rows

    def produce_entry(self, row: SourceRow) -> bytes:
        return _entry_bytes({"type": "produce", "row": row})

    def commit_entries(self, entries: list[tuple[int, int]]) -> bytes:
        return b"".join(
            _entry_bytes({"type": "commit", "partition": partition, "offset": offset})
            for partition, offset in entries
        )

    def load(self, data: bytes) -> None:
        """Rebuild state from a journal, skipping corrupt entries."""
        for entry in _decode_entries(data):
            kind = entry.get("type")
            if kind == "produce":
                try:
                    self.produce(source_row_from(entry.get("row")))
                except ValueError:
                    continue
            elif kind == "commit":
                try:
                    partition = _int_field(entry.get("partition"))
                    offset = _int_field(entry.get("offset"))
                except ValueError:
                    continue
                self.commit(partition, offset)


@dataclass
class SinkStore:
    """An ordered sink row store that either upserts by key or blindly appends."""

    mode: str = "upsert"
    rows: list[SinkRow] = field(default_factory=list)
    index: dict[tuple[int, int], int] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.mode not in STORE_MODES:
            raise ValueError(f"unknown sink mode: {self.mode!r}")

    def apply(self, rows: list[SinkRow], mode: str | None = None) -> None:
        """Apply one batch according to the effective mode."""
        effective = self.mode if mode is None else mode
        if effective not in STORE_MODES:
            raise ValueError(f"unknown sink mode: {effective!r}")
        for row in rows:
            if effective == "append":
                self.rows.append(row.copy())
                continue
            key = (row["partition"], row["offset"])
            existing = self.index.get(key)
            if existing is None:
                self.index[key] = len(self.rows)
                self.rows.append(row.copy())
            else:
                self.rows[existing] = row.copy()

    def batch_entry(self, rows: list[SinkRow], mode: str | None = None) -> bytes:
        effective = self.mode if mode is None else mode
        return _entry_bytes({"mode": effective, "rows": rows})

    def load(self, data: bytes) -> None:
        """Rebuild state from a journal, skipping blank or corrupt entries."""
        for entry in _decode_entries(data):
            mode = entry.get("mode")
            if not isinstance(mode, str) or mode not in STORE_MODES:
                continue
            try:
                rows = parse_sink_rows(entry.get("rows"))
            except ValueError:
                continue
            self.apply(rows, mode)
