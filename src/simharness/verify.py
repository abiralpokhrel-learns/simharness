"""Invariant protocol, violations, built-in data invariants and drift checks."""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Protocol, TypeAlias, TypeGuard

SINK_SCHEMA: Mapping[str, type] = MappingProxyType(
    {
        "partition": int,
        "offset": int,
        "key": str,
        "value": int,
        "checksum": int,
    }
)


@dataclass(frozen=True)
class Violation:
    """One invariant failure with machine-readable evidence."""

    invariant: str
    message: str
    evidence: dict[str, Any]


class Invariant(Protocol):
    """A named check over a run's final state."""

    name: str

    def check(self, state: dict[str, Any]) -> list[Violation]: ...


CheckResult: TypeAlias = bool | list[Violation]
CheckFn: TypeAlias = Callable[[dict[str, Any]], CheckResult]


class FunctionInvariant:
    """An invariant backed by a user-supplied function."""

    def __init__(self, name: str, check: CheckFn) -> None:
        self.name = name
        self._check = check

    def check(self, state: dict[str, Any]) -> list[Violation]:
        result = self._check(state)
        if isinstance(result, bool):
            if result:
                return []
            return [Violation(self.name, f"assertion failed: {self.name}", {})]
        return list(result)


def that(name: str, fn: CheckFn) -> Invariant:
    """Build an invariant from a function returning a bool or a list of violations."""
    if not name:
        raise ValueError("invariant name must be non-empty")
    return FunctionInvariant(name, fn)


def row_checksum(value: int) -> int:
    """Checksum used by the reference pipeline for transformed values."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError("value must be an int")
    return (value * 31 + 7) & 0xFFFF_FFFF


def _is_int(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _rows(state: dict[str, Any], key: str) -> list[dict[str, Any]] | None:
    raw = state.get(key, [])
    if not isinstance(raw, list):
        return None
    return [row for row in raw if isinstance(row, dict)]


def _keys(rows: Sequence[Mapping[str, Any]]) -> list[tuple[int, int]]:
    keys: list[tuple[int, int]] = []
    for row in rows:
        partition = row.get("partition")
        offset = row.get("offset")
        if _is_int(partition) and _is_int(offset):
            keys.append((partition, offset))
    return keys


def _invalid_state(invariant: str, key: str) -> list[Violation]:
    return [
        Violation(
            invariant=invariant,
            message=f"state entry {key!r} must be a list of row objects",
            evidence={"key": key},
        )
    ]


class NoLossInvariant:
    name = "no_loss"

    def check(self, state: dict[str, Any]) -> list[Violation]:
        source = _rows(state, "source")
        sink = _rows(state, "sink")
        if source is None:
            return _invalid_state(self.name, "source")
        if sink is None:
            return _invalid_state(self.name, "sink")
        sink_keys = set(_keys(sink))
        missing: list[dict[str, int]] = []
        seen: set[tuple[int, int]] = set()
        for partition, offset in _keys(source):
            key = (partition, offset)
            if key in seen:
                continue
            seen.add(key)
            if key not in sink_keys:
                missing.append({"partition": partition, "offset": offset})
        if not missing:
            return []
        return [
            Violation(
                self.name,
                f"{len(missing)} source rows are missing from the sink",
                {"missing": missing, "count": len(missing)},
            )
        ]


class NoDuplicatesInvariant:
    name = "no_duplicates"

    def check(self, state: dict[str, Any]) -> list[Violation]:
        sink = _rows(state, "sink")
        if sink is None:
            return _invalid_state(self.name, "sink")
        counts = Counter(_keys(sink))
        duplicates = [
            {"partition": partition, "offset": offset, "count": count}
            for (partition, offset), count in sorted(counts.items())
            if count > 1
        ]
        if not duplicates:
            return []
        return [
            Violation(
                self.name,
                f"{len(duplicates)} sink rows appear more than once",
                {"duplicates": duplicates},
            )
        ]


def _order_by_key(rows: Sequence[Mapping[str, Any]]) -> dict[str, list[tuple[int, int]]]:
    order: dict[str, list[tuple[int, int]]] = {}
    for row in rows:
        key = row.get("key")
        partition = row.get("partition")
        offset = row.get("offset")
        if isinstance(key, str) and _is_int(partition) and _is_int(offset):
            order.setdefault(key, []).append((partition, offset))
    return order


class PerKeyOrderInvariant:
    name = "per_key_order"

    def check(self, state: dict[str, Any]) -> list[Violation]:
        source = _rows(state, "source")
        sink = _rows(state, "sink")
        if source is None:
            return _invalid_state(self.name, "source")
        if sink is None:
            return _invalid_state(self.name, "sink")
        source_order = _order_by_key(source)
        sink_order = _order_by_key(sink)
        violations: list[Violation] = []
        for key in sorted(set(source_order) | set(sink_order)):
            expected = source_order.get(key, [])
            actual = sink_order.get(key, [])
            if expected != actual:
                violations.append(
                    Violation(
                        self.name,
                        f"sink order differs from source order for key {key!r}",
                        {"key": key, "expected": expected, "actual": actual},
                    )
                )
        return violations


class ChecksumMatchInvariant:
    name = "checksum_match"

    def __init__(self, recompute: Callable[[int], int] = row_checksum) -> None:
        self._recompute = recompute

    def check(self, state: dict[str, Any]) -> list[Violation]:
        sink = _rows(state, "sink")
        if sink is None:
            return _invalid_state(self.name, "sink")
        violations: list[Violation] = []
        for index, row in enumerate(sink):
            value = row.get("value")
            checksum = row.get("checksum")
            if not _is_int(value) or not _is_int(checksum):
                continue
            expected = self._recompute(value)
            if checksum != expected:
                violations.append(
                    Violation(
                        self.name,
                        f"sink row {index} has an invalid checksum",
                        {"index": index, "row": row, "expected": expected},
                    )
                )
        return violations


class OffsetMonotonicInvariant:
    name = "offset_monotonic"

    def check(self, state: dict[str, Any]) -> list[Violation]:
        source = _rows(state, "source")
        sink = _rows(state, "sink")
        raw_commits = state.get("commits", [])
        if source is None:
            return _invalid_state(self.name, "source")
        if sink is None:
            return _invalid_state(self.name, "sink")
        if not isinstance(raw_commits, list):
            return _invalid_state(self.name, "commits")

        offsets_by_partition: dict[int, list[int]] = {}
        for partition, offset in _keys(source):
            offsets_by_partition.setdefault(partition, []).append(offset)
        sink_keys = set(_keys(sink))
        last: dict[int, int] = {}
        violations: list[Violation] = []

        for index, commit in enumerate(raw_commits):
            if not isinstance(commit, dict):
                continue
            commit_partition = commit.get("partition")
            commit_offset = commit.get("offset")
            if not _is_int(commit_partition) or not _is_int(commit_offset):
                continue
            previous = last.get(commit_partition, -1)
            if commit_offset < previous:
                violations.append(
                    Violation(
                        self.name,
                        f"committed offset for partition {commit_partition} decreased",
                        {
                            "commit_index": index,
                            "partition": commit_partition,
                            "previous": previous,
                        },
                    )
                )
            effective = max(previous, commit_offset)
            last[commit_partition] = effective
            missing = [
                row_offset
                for row_offset in offsets_by_partition.get(commit_partition, [])
                if row_offset <= commit_offset
                and (commit_partition, row_offset) not in sink_keys
            ]
            if missing:
                violations.append(
                    Violation(
                        self.name,
                        f"partition {commit_partition} committed past rows missing from the sink",
                        {
                            "commit_index": index,
                            "partition": commit_partition,
                            "offset": commit_offset,
                            "missing": sorted(missing),
                        },
                    )
                )
        return violations


class SchemaRespectedInvariant:
    name = "schema_respected"

    def check(self, state: dict[str, Any]) -> list[Violation]:
        sink = _rows(state, "sink")
        if sink is None:
            return _invalid_state(self.name, "sink")
        violations: list[Violation] = []
        expected_fields = sorted(SINK_SCHEMA)
        for index, row in enumerate(sink):
            problems: list[str] = []
            fields = sorted(row)
            if fields != expected_fields:
                missing = [field for field in expected_fields if field not in row]
                extra = [field for field in fields if field not in SINK_SCHEMA]
                problems.append(f"fields differ (missing={missing}, extra={extra})")
            for field, expected_type in SINK_SCHEMA.items():
                if field not in row:
                    continue
                value = row[field]
                valid = _is_int(value) if expected_type is int else isinstance(value, expected_type)
                if not valid:
                    problems.append(f"{field} must be {expected_type.__name__}")
            if problems:
                violations.append(
                    Violation(
                        self.name,
                        f"sink row {index} does not match the schema",
                        {"index": index, "row": row, "problems": problems},
                    )
                )
        return violations


def drift(
    source_rows: Sequence[Mapping[str, Any]],
    replica_rows: Sequence[Mapping[str, Any]],
    key: str | Sequence[str],
) -> list[Violation]:
    """Compare two row sets by primary key; report missing, extra and differing rows."""
    key_fields = (key,) if isinstance(key, str) else tuple(key)
    if not key_fields:
        raise ValueError("key must name at least one field")

    def row_key(row: Mapping[str, Any]) -> tuple[Any, ...]:
        return tuple(row.get(field) for field in key_fields)

    source_map = {row_key(row): row for row in source_rows}
    replica_map = {row_key(row): row for row in replica_rows}
    missing = [
        {"key": list(row_key(row)), "row": dict(row)}
        for row in source_rows
        if row_key(row) not in replica_map
    ]
    extra = [
        {"key": list(row_key(row)), "row": dict(row)}
        for row in replica_rows
        if row_key(row) not in source_map
    ]
    differing = [
        {
            "key": list(row_key(row)),
            "source": dict(row),
            "replica": dict(replica_map[row_key(row)]),
        }
        for row in source_rows
        if row_key(row) in replica_map and replica_map[row_key(row)] != row
    ]
    violations: list[Violation] = []
    if missing:
        violations.append(
            Violation(
                "replica_matches_source",
                f"{len(missing)} rows are missing from the replica",
                {"kind": "missing", "rows": missing},
            )
        )
    if extra:
        violations.append(
            Violation(
                "replica_matches_source",
                f"{len(extra)} rows are extra in the replica",
                {"kind": "extra", "rows": extra},
            )
        )
    if differing:
        violations.append(
            Violation(
                "replica_matches_source",
                f"{len(differing)} rows differ between source and replica",
                {"kind": "differing", "rows": differing},
            )
        )
    return violations


class ReplicaMatchesSourceInvariant:
    name = "replica_matches_source"

    def __init__(
        self,
        *,
        key: str | Sequence[str] = ("partition", "offset"),
        source_key: str = "source",
        replica_key: str = "replica",
    ) -> None:
        self._key = key
        self._source_key = source_key
        self._replica_key = replica_key

    def check(self, state: dict[str, Any]) -> list[Violation]:
        source = _rows(state, self._source_key)
        replica = _rows(state, self._replica_key)
        if source is None:
            return _invalid_state(self.name, self._source_key)
        if replica is None:
            return _invalid_state(self.name, self._replica_key)
        return drift(source, replica, self._key)


def default_invariants() -> list[Invariant]:
    """Return one instance of every built-in invariant."""
    return [
        NoLossInvariant(),
        NoDuplicatesInvariant(),
        PerKeyOrderInvariant(),
        ChecksumMatchInvariant(),
        OffsetMonotonicInvariant(),
        SchemaRespectedInvariant(),
        ReplicaMatchesSourceInvariant(),
    ]
