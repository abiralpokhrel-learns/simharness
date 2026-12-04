"""Trace events, hash chain, replay and divergence detection.

A trace is an append-only sequence of events. Every event is folded into a SHA-256 hash
chain, so the final digest commits to the full ordered history. Hashing always uses
canonical JSON: sorted keys, compact separators and ASCII-only output.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from simharness.runner import RunResult, Scenario

GENESIS_HASH = sha256(b"simharness-trace-v1").digest()

TRACE_EVENT_KINDS = frozenset(
    {
        "sched",
        "send",
        "deliver",
        "drop",
        "dup",
        "disk_write",
        "disk_fsync",
        "disk_crash",
        "fault",
        "node_kill",
        "node_restart",
        "app",
        "stop",
    }
)


def canonical_json(obj: object) -> str:
    """Serialise an object as canonical JSON, the only form used for hashing."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _require_int(value: object, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field} must be an int, got {type(value).__name__}")
    return value


def _require_str(value: object, field: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field} must be a str, got {type(value).__name__}")
    return value


@dataclass(frozen=True)
class Event:
    """One immutable trace event."""

    seq: int
    t_ns: int
    kind: str
    node: str
    detail: dict[str, Any]

    def __post_init__(self) -> None:
        _require_int(self.seq, "seq")
        _require_int(self.t_ns, "t_ns")
        _require_str(self.kind, "kind")
        _require_str(self.node, "node")
        if self.seq < 0:
            raise ValueError("seq must be non-negative")
        if self.t_ns < 0:
            raise ValueError("t_ns must be non-negative")
        if self.kind not in TRACE_EVENT_KINDS:
            raise ValueError(f"unknown trace event kind: {self.kind!r}")
        if not isinstance(self.detail, dict):
            raise TypeError("detail must be a dict")

    def to_json(self) -> dict[str, Any]:
        """Return the event as a JSON-compatible dict."""
        return {
            "seq": self.seq,
            "t_ns": self.t_ns,
            "kind": self.kind,
            "node": self.node,
            "detail": self.detail,
        }

    @classmethod
    def from_json(cls, obj: Mapping[str, Any]) -> Event:
        """Build an event from decoded JSON, validating every field."""
        detail = obj.get("detail")
        if not isinstance(detail, dict):
            raise TypeError("detail must be an object")
        return cls(
            seq=_require_int(obj.get("seq"), "seq"),
            t_ns=_require_int(obj.get("t_ns"), "t_ns"),
            kind=_require_str(obj.get("kind"), "kind"),
            node=_require_str(obj.get("node"), "node"),
            detail=dict(detail),
        )


def event_bytes(event: Event) -> bytes:
    """Canonical byte encoding of an event for the hash chain."""
    return canonical_json(event.to_json()).encode("ascii")


def extend_hash(previous: bytes, event: Event) -> bytes:
    """Fold one event into a hash chain."""
    return sha256(previous + event_bytes(event)).digest()


class DivergenceError(AssertionError):
    """Raised when a replay does not reproduce the expected trace or hash."""

    def __init__(
        self,
        index: int,
        expected: Event | None,
        actual: Event | None,
        *,
        expected_hash: str | None = None,
        actual_hash: str | None = None,
    ) -> None:
        self.index = index
        self.expected = expected
        self.actual = actual
        self.expected_hash = expected_hash
        self.actual_hash = actual_hash
        if expected_hash is not None or actual_hash is not None:
            message = (
                f"trace hash mismatch after {index} events: "
                f"expected={expected_hash} actual={actual_hash}"
            )
        else:
            message = (
                f"trace divergence at event {index}: expected={expected!r} actual={actual!r}"
            )
        super().__init__(message)


def compare_events(expected: Sequence[Event], actual: Sequence[Event]) -> None:
    """Raise DivergenceError at the first index where two traces differ."""
    limit = min(len(expected), len(actual))
    for index in range(limit):
        if expected[index] != actual[index]:
            raise DivergenceError(index, expected[index], actual[index])
    if len(expected) != len(actual):
        expected_event = expected[limit] if limit < len(expected) else None
        actual_event = actual[limit] if limit < len(actual) else None
        raise DivergenceError(limit, expected_event, actual_event)


class Trace:
    """Append-only event log with a running hash chain."""

    def __init__(self) -> None:
        self._events: list[Event] = []
        self._hash = GENESIS_HASH
        self._hex = GENESIS_HASH.hex()

    def __len__(self) -> int:
        return len(self._events)

    def __iter__(self) -> Iterable[Event]:
        return iter(self._events)

    @property
    def events(self) -> tuple[Event, ...]:
        """Immutable snapshot of the events appended so far."""
        return tuple(self._events)

    @property
    def hash(self) -> str:
        """Hex digest of the chain after the last appended event."""
        return self._hex

    def append(self, event: Event) -> Event:
        """Append an event, enforcing contiguous sequence numbers."""
        if event.seq != len(self._events):
            raise ValueError(
                f"event seq {event.seq} does not match next sequence {len(self._events)}"
            )
        self._hash = extend_hash(self._hash, event)
        self._hex = self._hash.hex()
        self._events.append(event)
        return event

    def log(self, t_ns: int, kind: str, node: str = "", **detail: Any) -> Event:
        """Create and append an event."""
        event = Event(seq=len(self._events), t_ns=t_ns, kind=kind, node=node, detail=detail)
        return self.append(event)

    def to_jsonl(self) -> str:
        """Serialise every event with its running hash, one JSON object per line."""
        lines: list[str] = []
        running = GENESIS_HASH
        for event in self._events:
            running = extend_hash(running, event)
            record = event.to_json()
            record["hash"] = running.hex()
            lines.append(canonical_json(record))
        if not lines:
            return ""
        return "\n".join(lines) + "\n"


def events_from_jsonl(text: str) -> list[Event]:
    """Parse a saved JSONL trace, validating sequence numbers and running hashes."""
    events: list[Event] = []
    running = GENESIS_HASH
    for line_number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            decoded = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"invalid JSON on line {line_number}: {exc.msg}") from exc
        if not isinstance(decoded, dict):
            raise TypeError(f"line {line_number} is not a JSON object")
        try:
            event = Event.from_json(decoded)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"invalid event on line {line_number}: {exc}") from exc
        if event.seq != len(events):
            raise ValueError(
                f"event sequence mismatch on line {line_number}: "
                f"expected {len(events)}, got {event.seq}"
            )
        running = extend_hash(running, event)
        saved_hash = decoded.get("hash")
        if saved_hash is not None and saved_hash != running.hex():
            raise ValueError(f"hash chain mismatch on line {line_number}")
        events.append(event)
    return events


def load_trace_jsonl(path: str | Path) -> list[Event]:
    """Read and validate a saved JSONL trace from disk."""
    return events_from_jsonl(Path(path).read_text(encoding="utf-8"))


def replay(
    scenario: Scenario,
    seed: int,
    plan: Sequence[Mapping[str, Any]] | None = None,
    *,
    expect_hash: str | None = None,
    expect_trace: Sequence[Event] | Trace | None = None,
) -> RunResult:
    """Rerun a scenario and prove it reproduces the expected trace or hash."""
    from simharness.runner import _execute

    world, result = _execute(scenario, seed, plan)
    if expect_trace is not None:
        expected = (
            list(expect_trace.events) if isinstance(expect_trace, Trace) else list(expect_trace)
        )
        compare_events(expected, world.trace.events)
    if expect_hash is not None and result.trace_hash != expect_hash:
        raise DivergenceError(
            len(world.trace.events),
            None,
            None,
            expected_hash=expect_hash,
            actual_hash=result.trace_hash,
        )
    return result
