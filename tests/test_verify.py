"""Built-in invariants, each with hand-built passing and failing states."""

from __future__ import annotations

from typing import Any

import pytest

from simharness.verify import (
    ChecksumMatchInvariant,
    NoDuplicatesInvariant,
    NoLossInvariant,
    OffsetMonotonicInvariant,
    PerKeyOrderInvariant,
    ReplicaMatchesSourceInvariant,
    SchemaRespectedInvariant,
    Violation,
    default_invariants,
    drift,
    row_checksum,
    that,
)


def source(partition: int, offset: int, key: str = "k", value: int = 0) -> dict[str, Any]:
    return {"key": key, "value": value, "partition": partition, "offset": offset}


def sink(
    partition: int,
    offset: int,
    key: str = "k",
    value: int = 0,
    checksum: int | None = None,
) -> dict[str, Any]:
    return {
        "partition": partition,
        "offset": offset,
        "key": key,
        "value": value,
        "checksum": row_checksum(value) if checksum is None else checksum,
    }


def test_no_loss_passes_when_every_source_row_reaches_the_sink() -> None:
    state = {
        "source": [source(0, 0), source(0, 1), source(1, 0)],
        "sink": [sink(0, 0), sink(0, 1), sink(1, 0)],
    }
    assert NoLossInvariant().check(state) == []


def test_no_loss_reports_missing_rows_with_evidence() -> None:
    state = {
        "source": [source(0, 0), source(0, 1), source(1, 0)],
        "sink": [sink(0, 0)],
    }
    violations = NoLossInvariant().check(state)
    assert len(violations) == 1
    assert violations[0].invariant == "no_loss"
    assert violations[0].evidence["count"] == 2
    assert violations[0].evidence["missing"] == [
        {"partition": 0, "offset": 1},
        {"partition": 1, "offset": 0},
    ]


def test_no_loss_rejects_invalid_state_shape() -> None:
    violations = NoLossInvariant().check({"source": "nope", "sink": []})
    assert [violation.invariant for violation in violations] == ["no_loss"]
    assert violations[0].evidence == {"key": "source"}


def test_no_duplicates_passes_for_unique_sink_keys() -> None:
    state = {"sink": [sink(0, 0), sink(0, 1)]}
    assert NoDuplicatesInvariant().check(state) == []


def test_no_duplicates_reports_repeated_sink_keys() -> None:
    state = {"sink": [sink(0, 0), sink(0, 1), sink(0, 0)]}
    violations = NoDuplicatesInvariant().check(state)
    assert len(violations) == 1
    assert violations[0].evidence["duplicates"] == [
        {"partition": 0, "offset": 0, "count": 2}
    ]


def _key_order_state(sink_rows: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "source": [source(0, 0, key="a"), source(0, 1, key="a"), source(1, 0, key="b")],
        "sink": sink_rows,
    }


def test_per_key_order_passes_when_sink_order_matches_source_order() -> None:
    state = _key_order_state([sink(0, 0, key="a"), sink(0, 1, key="a"), sink(1, 0, key="b")])
    assert PerKeyOrderInvariant().check(state) == []


def test_per_key_order_reports_reordered_rows_per_key() -> None:
    state = _key_order_state([sink(0, 1, key="a"), sink(0, 0, key="a"), sink(1, 0, key="b")])
    violations = PerKeyOrderInvariant().check(state)
    assert len(violations) == 1
    assert violations[0].evidence["key"] == "a"
    assert violations[0].evidence["expected"] == [(0, 0), (0, 1)]
    assert violations[0].evidence["actual"] == [(0, 1), (0, 0)]


def test_checksum_match_passes_for_recomputed_checksums() -> None:
    state = {"sink": [sink(0, 0, value=5), sink(0, 1, value=9)]}
    assert ChecksumMatchInvariant().check(state) == []


def test_checksum_match_reports_each_bad_row() -> None:
    state = {"sink": [sink(0, 0, value=5), sink(0, 1, value=9, checksum=0)]}
    violations = ChecksumMatchInvariant().check(state)
    assert len(violations) == 1
    assert violations[0].evidence["index"] == 1
    assert violations[0].evidence["expected"] == row_checksum(9)


def test_checksum_match_accepts_a_custom_recompute() -> None:
    invariant = ChecksumMatchInvariant(lambda value: value + 100)
    state = {"sink": [sink(0, 0, value=5, checksum=105)]}
    assert invariant.check(state) == []


def test_offset_monotonic_passes_for_increasing_commits_backed_by_sink_rows() -> None:
    state = {
        "source": [source(0, 0), source(0, 1), source(0, 2)],
        "sink": [sink(0, 0), sink(0, 1), sink(0, 2)],
        "commits": [
            {"partition": 0, "offset": 0},
            {"partition": 0, "offset": 2},
        ],
    }
    assert OffsetMonotonicInvariant().check(state) == []


def test_offset_monotonic_reports_decreasing_commit() -> None:
    state = {
        "source": [source(0, 0), source(0, 1), source(0, 2)],
        "sink": [sink(0, 0), sink(0, 1), sink(0, 2)],
        "commits": [
            {"partition": 0, "offset": 2},
            {"partition": 0, "offset": 1},
        ],
    }
    violations = OffsetMonotonicInvariant().check(state)
    assert [violation.message for violation in violations] == [
        "committed offset for partition 0 decreased"
    ]
    assert violations[0].evidence["previous"] == 2


def test_offset_monotonic_reports_commit_past_missing_rows() -> None:
    state = {
        "source": [source(0, 0), source(0, 1), source(0, 2)],
        "sink": [sink(0, 0), sink(0, 2)],
        "commits": [{"partition": 0, "offset": 2}],
    }
    violations = OffsetMonotonicInvariant().check(state)
    assert len(violations) == 1
    assert violations[0].evidence["missing"] == [1]


def test_offset_monotonic_rejects_non_object_commits() -> None:
    state = {
        "source": [source(0, 0)],
        "sink": [sink(0, 0)],
        "commits": ["not-a-commit"],
    }
    assert OffsetMonotonicInvariant().check(state) == []


def test_schema_respected_passes_for_exact_schema() -> None:
    state = {"sink": [sink(0, 0, value=3)]}
    assert SchemaRespectedInvariant().check(state) == []


@pytest.mark.parametrize(
    "row",
    [
        {"partition": 0, "offset": 0, "key": "k", "value": 1},
        {**sink(0, 0), "extra": True},
        {**sink(0, 0), "partition": "0"},
        {**sink(0, 0), "value": True},
        {**sink(0, 0), "key": 7},
    ],
)
def test_schema_respected_reports_missing_extra_and_mistyped_fields(
    row: dict[str, Any],
) -> None:
    violations = SchemaRespectedInvariant().check({"sink": [row]})
    assert len(violations) == 1
    assert violations[0].evidence["row"] == row


def test_replica_matches_source_passes_for_equal_rows() -> None:
    state = {
        "source": [source(0, 0, value=1), source(0, 1, value=2)],
        "replica": [source(0, 0, value=1), source(0, 1, value=2)],
    }
    assert ReplicaMatchesSourceInvariant().check(state) == []


def test_drift_reports_missing_extra_and_differing_rows_separately() -> None:
    source_rows = [source(0, 0, value=1), source(0, 1, value=2)]
    replica_rows = [source(0, 1, value=99), source(0, 2, value=3)]

    violations = drift(source_rows, replica_rows, ("partition", "offset"))
    kinds = [violation.evidence["kind"] for violation in violations]
    assert kinds == ["missing", "extra", "differing"]
    assert violations[0].evidence["rows"][0]["key"] == [0, 0]
    assert violations[1].evidence["rows"][0]["key"] == [0, 2]
    assert violations[2].evidence["rows"][0]["key"] == [0, 1]


def test_drift_requires_a_primary_key() -> None:
    with pytest.raises(ValueError, match="key"):
        drift([], [], ())


def test_that_wraps_bool_and_violation_functions() -> None:
    passing = that("ok", lambda state: True)
    failing = that("nope", lambda state: False)
    custom = that("custom", lambda state: [Violation("custom", "details", {"x": 1})])

    assert passing.check({}) == []
    assert failing.check({})[0].message == "assertion failed: nope"
    assert custom.check({})[0].evidence == {"x": 1}
    with pytest.raises(ValueError, match="non-empty"):
        that("", lambda state: True)


def test_default_invariants_cover_the_whole_catalogue() -> None:
    names = [invariant.name for invariant in default_invariants()]
    assert names == [
        "no_loss",
        "no_duplicates",
        "per_key_order",
        "checksum_match",
        "offset_monotonic",
        "schema_respected",
        "replica_matches_source",
    ]
