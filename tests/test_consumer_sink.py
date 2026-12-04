"""Reference pipeline model, durable stores, variants and end-to-end runs."""

from __future__ import annotations

import pytest

from consumer_sink import ConsumerSinkScenario, make_source_rows, transform_row
from consumer_sink.model import SinkRow, SourceRow
from consumer_sink.store import BrokerStore, SinkStore
from simharness.runner import _execute, run
from simharness.verify import row_checksum


def sink_row(partition: int, offset: int, value: int = 0) -> SinkRow:
    return SinkRow(
        partition=partition,
        offset=offset,
        key=f"k{partition}-{offset}",
        value=value,
        checksum=row_checksum(value),
    )


def test_source_rows_cover_partitions_offsets_and_repeat_keys() -> None:
    rows = make_source_rows(80)
    assert len(rows) == 80
    keys = {(row["partition"], row["offset"]) for row in rows}
    assert keys == {(partition, offset) for partition in range(4) for offset in range(20)}
    assert len({row["key"] for row in rows}) < len(rows)


def test_transform_is_pure_and_adds_a_valid_checksum() -> None:
    row = SourceRow(key="k", value=5, partition=2, offset=7)
    transformed = transform_row(row)
    assert transformed == {
        "partition": 2,
        "offset": 7,
        "key": "k",
        "value": 11,
        "checksum": row_checksum(11),
    }
    assert row == SourceRow(key="k", value=5, partition=2, offset=7)


def test_upsert_store_replaces_by_key_and_preserves_first_position() -> None:
    store = SinkStore("upsert")
    store.apply([sink_row(0, 0, value=1), sink_row(0, 1, value=2)])
    store.apply([sink_row(0, 0, value=9), sink_row(0, 2, value=3)])

    assert [(row["partition"], row["offset"], row["value"]) for row in store.rows] == [
        (0, 0, 9),
        (0, 1, 2),
        (0, 2, 3),
    ]


def test_append_store_keeps_duplicate_rows() -> None:
    store = SinkStore("append")
    store.apply([sink_row(0, 0, value=1)])
    store.apply([sink_row(0, 0, value=1)])

    assert len(store.rows) == 2
    assert store.rows[0] == store.rows[1]


def test_sink_journal_roundtrip_and_corrupt_lines_are_skipped() -> None:
    original = SinkStore("upsert")
    original.apply([sink_row(0, 0, value=1), sink_row(0, 1, value=2)])
    data = original.batch_entry(original.rows)

    restored = SinkStore("upsert")
    restored.load(b"not-json\n" + data)
    assert restored.rows == original.rows

    append_data = SinkStore("append").batch_entry([sink_row(0, 0, value=1)])
    appended = SinkStore("append")
    appended.load(append_data)
    appended.load(append_data)
    assert len(appended.rows) == 2


def test_broker_journal_roundtrip_and_monotonic_commits() -> None:
    store = BrokerStore()
    first = SourceRow(key="a", value=1, partition=0, offset=0)
    second = SourceRow(key="b", value=2, partition=0, offset=1)
    assert store.produce(first)
    assert not store.produce(first)
    assert store.commit(0, 1)
    assert not store.commit(0, 0)
    assert store.commit(1, 4)

    data = (
        store.produce_entry(first)
        + store.produce_entry(second)
        + store.commit_entries([(0, 1), (1, 4)])
    )
    restored = BrokerStore()
    restored.load(b"garbage\n" + data)

    assert list(restored.log) == [(0, 0), (0, 1)]
    assert restored.committed == {0: 1, 1: 4}
    assert restored.history == [
        {"partition": 0, "offset": 1},
        {"partition": 1, "offset": 4},
    ]


def test_broker_fetch_returns_only_uncommitted_rows_in_log_order() -> None:
    store = BrokerStore()
    store.produce(SourceRow(key="a", value=0, partition=0, offset=0))
    store.produce(SourceRow(key="b", value=1, partition=1, offset=0))
    store.produce(SourceRow(key="c", value=2, partition=0, offset=1))
    store.commit(0, 0)

    rows = store.rows_after_committed(10)
    assert [(row["partition"], row["offset"]) for row in rows] == [(1, 0), (0, 1)]
    assert [row["offset"] for row in store.rows_after_committed(1)] == [0]
    assert store.rows_after_committed(1)[0]["partition"] == 1


def test_variants_select_the_expected_behaviour() -> None:
    correct = ConsumerSinkScenario("correct")
    assert (correct.sink_mode, correct.fsync_sink, correct.commit_before_write) == (
        "upsert",
        True,
        False,
    )

    before = ConsumerSinkScenario("commit_before_write")
    assert before.commit_before_write
    assert before.sink_mode == "upsert"
    assert before.fsync_sink

    append = ConsumerSinkScenario("non_idempotent_write")
    assert append.sink_mode == "append"
    assert append.fsync_sink
    assert not append.commit_before_write

    no_fsync = ConsumerSinkScenario("no_fsync_sink")
    assert no_fsync.sink_mode == "upsert"
    assert not no_fsync.fsync_sink
    assert not no_fsync.commit_before_write


def test_pipeline_rejects_invalid_configuration() -> None:
    with pytest.raises(ValueError, match="bug variant"):
        ConsumerSinkScenario("bogus")
    with pytest.raises(ValueError, match="rows"):
        ConsumerSinkScenario(rows=0)
    with pytest.raises(ValueError, match="batch_size"):
        ConsumerSinkScenario(batch_size=0)


def test_correct_pipeline_completes_with_no_violations() -> None:
    result = run(
        ConsumerSinkScenario("correct", rows=80),
        4,
        duration_ns=30_000_000_000,
        max_events=200_000,
    )

    assert result.stop_reason == "idle"
    assert result.violations == []
    assert result.events > 0
    assert len(result.trace_hash) == 64


def test_pipeline_final_state_contains_every_row() -> None:
    scenario = ConsumerSinkScenario("correct", rows=80)
    world, _ = _execute(
        scenario,
        4,
        duration_ns=30_000_000_000,
        max_events=200_000,
    )
    state = scenario.final_state(world)

    assert len(state["sink"]) == 80
    assert len(state["source"]) == 80
    assert len({(row["partition"], row["offset"]) for row in state["sink"]}) == 80
    assert state["commits"]
    assert {row["partition"] for row in state["commits"]} == {0, 1, 2, 3}
    kinds = {event.kind for event in world.trace.events}
    assert {"disk_write", "disk_fsync", "send", "deliver"} <= kinds


def test_pipeline_trace_is_deterministic_across_runs() -> None:
    scenario = ConsumerSinkScenario("correct", rows=40)
    first = run(scenario, 7, duration_ns=30_000_000_000, max_events=200_000)
    second = run(scenario, 7, duration_ns=30_000_000_000, max_events=200_000)

    assert first.trace_hash == second.trace_hash
    assert first.final_state_hash == second.final_state_hash
    assert first.violations == second.violations == []
