"""Trace hash-chain and divergence tests."""

from __future__ import annotations

import json
from hashlib import sha256

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from simharness.trace import (
    GENESIS_HASH,
    DivergenceError,
    Event,
    Trace,
    canonical_json,
    compare_events,
    event_bytes,
)


def make_event(
    seq: int,
    *,
    t_ns: int = 0,
    kind: str = "app",
    node: str = "n1",
    **detail: object,
) -> Event:
    return Event(seq=seq, t_ns=t_ns, kind=kind, node=node, detail=dict(detail))


def test_canonical_json_is_sorted_compact_and_ascii() -> None:
    assert canonical_json({"b": 1, "a": [2, 3]}) == '{"a":[2,3],"b":1}'
    assert canonical_json({"x": "\u00e9"}) == '{"x":"\\u00e9"}'


JSON_SCALARS = st.none() | st.booleans() | st.integers() | st.text()
JSON_VALUES = st.recursive(
    JSON_SCALARS,
    lambda children: st.lists(children) | st.dictionaries(st.text(), children),
    max_leaves=20,
)


@given(JSON_VALUES)
@settings(max_examples=50, derandomize=True, deadline=None)
def test_canonical_json_roundtrips_and_is_stable(value: object) -> None:
    first = canonical_json(value)
    assert json.loads(first) == value
    assert canonical_json(json.loads(first)) == first


def test_hash_chain_matches_definition() -> None:
    trace = Trace()
    first = trace.log(5, "app", "n1", value=1)
    second = trace.log(7, "send", "n1", value=2)

    h0 = sha256(GENESIS_HASH + event_bytes(first)).digest()
    h1 = sha256(h0 + event_bytes(second)).digest()

    assert trace.hash == h1.hex()


def test_empty_trace_hash_is_genesis() -> None:
    assert Trace().hash == GENESIS_HASH.hex()


def test_append_enforces_sequence_numbers() -> None:
    trace = Trace()
    trace.append(make_event(0))
    with pytest.raises(ValueError, match="does not match next sequence"):
        trace.append(make_event(2))


def test_invalid_event_fields_are_rejected() -> None:
    with pytest.raises(ValueError, match="unknown trace event kind"):
        make_event(0, kind="bogus")
    with pytest.raises(TypeError, match="seq must be an int"):
        make_event(True)
    with pytest.raises(ValueError, match="t_ns must be non-negative"):
        make_event(0, t_ns=-1)
    with pytest.raises(ValueError, match="seq must be non-negative"):
        make_event(-1)


def test_event_json_roundtrip() -> None:
    event = make_event(3, t_ns=9, kind="disk_write", node="n2", path="/x", data="00")
    assert Event.from_json(json.loads(canonical_json(event.to_json()))) == event


def test_jsonl_records_carry_running_hashes() -> None:
    trace = Trace()
    trace.log(0, "app", "n1", action="one")
    trace.log(4, "app", "n1", action="two")

    lines = trace.to_jsonl().splitlines()
    assert len(lines) == 2
    records = [json.loads(line) for line in lines]
    assert [record["seq"] for record in records] == [0, 1]
    assert records[1]["hash"] == trace.hash


def test_compare_events_reports_first_difference() -> None:
    expected = [make_event(0), make_event(1, value=1), make_event(2)]
    actual = [make_event(0), make_event(1, value=2), make_event(2)]

    with pytest.raises(DivergenceError) as info:
        compare_events(expected, actual)
    assert info.value.index == 1
    assert info.value.expected == expected[1]
    assert info.value.actual == actual[1]


def test_compare_events_reports_length_mismatch() -> None:
    expected = [make_event(0), make_event(1)]
    actual = [make_event(0)]

    with pytest.raises(DivergenceError) as info:
        compare_events(expected, actual)
    assert info.value.index == 1
    assert info.value.expected == expected[1]
    assert info.value.actual is None
