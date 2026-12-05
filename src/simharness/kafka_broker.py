"""A deterministic Kafka broker model for virtualised tape replay.

The model is built from a v2 interaction tape's own events. It keeps a log of the
records the shadow consumer polled, the consumer-group assignment at every virtual
time, per-partition delivery cursors, and per-partition committed offsets.

Rebalances come from the tape's ``assign`` / ``revoke`` / ``lost`` events. A
revoked partition is paused until a later ``assign``; ``lost`` additionally
removes the consumer from the group. Delivery is only served to the consumer that
owns a partition, in offset order within that partition. The broker itself can be
marked down (``kill_node``) and up (``restart_node``).

Commit values on tape events use Kafka's convention: the recorded offset is the
*next* offset to consume. The model stores the last consumed offset, so a restart
resumes at the first record after the last committed offset. ``TapeIO.commit``
reports the last processed offset, matching the reference pipeline, and the model
records it directly.

Tapes without rebalance events (v1 delivery tapes never reach this module, and
v2 tapes that only contain polls) fall back to an implicit single-consumer
assignment for every recorded partition, which keeps the older generic
at-least-once behaviour.
"""

from __future__ import annotations

import base64
import binascii
from bisect import bisect_right
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from simharness.tape import Tape, TapeDelivery, TapeEvent

Partition = tuple[str, int]


class KafkaBrokerError(ValueError):
    """A tape event cannot be represented by the broker model."""


@dataclass(frozen=True)
class BrokerRecord:
    """One record in the modelled partition log."""

    seq: int
    topic: str
    partition: int
    offset: int
    t_ns: int
    payload: bytes
    key: bytes | None = None
    headers: tuple[tuple[str, bytes | None], ...] = ()

    @property
    def partition_key(self) -> Partition:
        """The ``(topic, partition)`` pair this record belongs to."""
        return (self.topic, self.partition)


def _as_int(value: object, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise KafkaBrokerError(f"{field} must be an int")
    return value


def _as_non_negative_int(value: object, field: str) -> int:
    number = _as_int(value, field)
    if number < 0:
        raise KafkaBrokerError(f"{field} must be non-negative")
    return number


def _decode_bytes(value: object, field: str) -> bytes | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise KafkaBrokerError(f"{field} must be base64 text or null")
    try:
        return base64.b64decode(value.encode("ascii"), validate=True)
    except (binascii.Error, UnicodeEncodeError) as exc:
        raise KafkaBrokerError(f"{field} is not valid base64") from exc


def _record_from_json(raw: object, seq: int, t_ns: int) -> BrokerRecord:
    if not isinstance(raw, Mapping):
        raise KafkaBrokerError("poll record must be an object")
    topic = raw.get("topic")
    if not isinstance(topic, str) or not topic:
        raise KafkaBrokerError("poll record topic must be a non-empty str")
    partition = _as_int(raw.get("partition"), "poll record partition")
    offset = _as_int(raw.get("offset"), "poll record offset")
    value = _decode_bytes(raw.get("value"), "poll record value")
    key = _decode_bytes(raw.get("key"), "poll record key")
    headers: list[tuple[str, bytes | None]] = []
    raw_headers = raw.get("headers")
    if raw_headers is not None:
        if not isinstance(raw_headers, list):
            raise KafkaBrokerError("poll record headers must be a list or null")
        for item in raw_headers:
            if not isinstance(item, list) or len(item) != 2:
                raise KafkaBrokerError("poll record header must be a [name, value] pair")
            name = item[0]
            if not isinstance(name, str):
                raise KafkaBrokerError("poll record header name must be a str")
            headers.append((name, _decode_bytes(item[1], "poll record header value")))
    return BrokerRecord(
        seq=seq,
        topic=topic,
        partition=partition,
        offset=offset,
        t_ns=t_ns,
        payload=b"" if value is None else value,
        key=key,
        headers=tuple(headers),
    )


def _event_partitions(event: TapeEvent) -> list[Partition]:
    raw = event.data.get("partitions")
    if not isinstance(raw, list):
        raise KafkaBrokerError(f"event {event.seq}: {event.op} needs partitions")
    partitions: list[Partition] = []
    for item in raw:
        if not isinstance(item, Mapping):
            raise KafkaBrokerError(f"event {event.seq}: partition entry must be an object")
        topic = item.get("topic")
        if not isinstance(topic, str) or not topic:
            raise KafkaBrokerError(f"event {event.seq}: partition topic must be a non-empty str")
        partition = _as_int(item.get("partition"), f"event {event.seq} partition")
        partitions.append((topic, partition))
    return partitions


def _event_commit_entries(event: TapeEvent) -> list[tuple[Partition, int]]:
    """Read commit offsets, preferring the broker result over the request."""
    for field in ("result", "offsets"):
        raw = event.data.get(field)
        if raw is None:
            continue
        if not isinstance(raw, list):
            raise KafkaBrokerError(f"event {event.seq}: commit {field} must be a list")
        entries: list[tuple[Partition, int]] = []
        for item in raw:
            if not isinstance(item, Mapping):
                raise KafkaBrokerError(f"event {event.seq}: commit entry must be an object")
            topic = item.get("topic")
            if not isinstance(topic, str) or not topic:
                raise KafkaBrokerError(
                    f"event {event.seq}: commit topic must be a non-empty str"
                )
            partition = _as_int(item.get("partition"), f"event {event.seq} commit partition")
            offset = item.get("offset")
            if offset is None:
                continue
            next_offset = _as_int(offset, f"event {event.seq} commit offset")
            if next_offset >= 0:
                entries.append(((topic, partition), next_offset))
        if entries:
            return entries
    return []


class KafkaBrokerModel:
    """Partition log, consumer-group assignment and commit tracking."""

    def __init__(self, *, consumer: str = "consumer") -> None:
        if not isinstance(consumer, str) or not consumer:
            raise ValueError("consumer must be a non-empty str")
        self._consumer = consumer
        self._records: dict[Partition, list[BrokerRecord]] = {}
        self._offsets: dict[Partition, list[int]] = {}
        self._owners: dict[Partition, str] = {}
        self._paused: set[Partition] = set()
        self._committed: dict[Partition, int] = {}
        self._cursors: dict[Partition, int] = {}
        self._delivered: dict[Partition, int] = {}
        self._events: tuple[TapeEvent, ...] = ()
        self._event_index = 0
        self._now_ns = 0
        self._broker_alive = True
        self._members: set[str] = set()
        self._generation = 0
        self._implicit_assignment = False
        self._default_topic: str | None = None

    @classmethod
    def from_tape(cls, tape: Tape, *, consumer: str = "consumer") -> KafkaBrokerModel:
        """Build a model from a v2 interaction tape's own events."""
        if tape.version != 2:
            raise ValueError("the broker model requires a v2 interaction tape")
        model = cls(consumer=consumer)
        model._load(tape)
        return model

    def _load(self, tape: Tape) -> None:
        by_partition: dict[Partition, list[BrokerRecord]] = {}
        seen: set[tuple[Partition, int]] = set()
        seq = 0
        for event in tape.events:
            if event.op != "poll":
                continue
            raw_records = event.data.get("records", [])
            if not isinstance(raw_records, list):
                raise KafkaBrokerError(f"event {event.seq}: poll records must be a list")
            for raw in raw_records:
                record = _record_from_json(raw, seq, event.t_ns)
                seq += 1
                partition_key = record.partition_key
                dedupe_key = (partition_key, record.offset)
                if dedupe_key in seen:
                    continue
                seen.add(dedupe_key)
                by_partition.setdefault(partition_key, []).append(record)
        for records in by_partition.values():
            records.sort(key=lambda record: (record.offset, record.seq))
        self._records = by_partition
        self._offsets = {
            partition_key: [record.offset for record in records]
            for partition_key, records in by_partition.items()
        }
        self._events = tape.events
        self._implicit_assignment = not any(
            event.op in {"assign", "revoke", "lost"} for event in tape.events
        )
        topic = tape.meta.get("topic")
        if isinstance(topic, str) and topic:
            self._default_topic = topic
        elif len({topic_name for topic_name, _ in by_partition}) == 1:
            self._default_topic = next(iter(by_partition))[0]
        for partition_key in self._records:
            self._reset_cursor(partition_key)
        if self._implicit_assignment and by_partition:
            self._members.add(self._consumer)
            for partition_key in self._records:
                self._owners[partition_key] = self._consumer
        self.advance(0)

    @property
    def consumer(self) -> str:
        """The single consumer name used by tape-driven assignment."""
        return self._consumer

    @property
    def broker_alive(self) -> bool:
        """Whether the broker is currently serving deliveries."""
        return self._broker_alive

    @property
    def generation(self) -> int:
        """Group generation, bumped by assignment and lost-membership events."""
        return self._generation

    @property
    def group_members(self) -> frozenset[str]:
        """Consumers currently in the modelled group."""
        return frozenset(self._members)

    @property
    def partitions(self) -> tuple[Partition, ...]:
        """Every partition present in the tape's polled records."""
        return tuple(sorted(self._records))

    @property
    def now_ns(self) -> int:
        """The model's current virtual time."""
        return self._now_ns

    def advance(self, now_ns: int) -> None:
        """Apply every recorded rebalance or commit event due by ``now_ns``."""
        now = _as_non_negative_int(now_ns, "now_ns")
        if now < self._now_ns:
            raise ValueError("broker model time must not go backwards")
        self._now_ns = now
        while (
            self._event_index < len(self._events)
            and self._events[self._event_index].t_ns <= now
        ):
            event = self._events[self._event_index]
            self._event_index += 1
            self._apply_event(event)

    def _apply_event(self, event: TapeEvent) -> None:
        if event.op == "assign":
            self.assign(_event_partitions(event), self._consumer)
        elif event.op == "revoke":
            self.revoke(_event_partitions(event), self._consumer)
        elif event.op == "lost":
            self.lost(_event_partitions(event), self._consumer)
        elif event.op == "commit":
            for partition_key, next_offset in _event_commit_entries(event):
                # A recorded commit must never skip a record this replay has not
                # delivered yet (the consumer may have been killed or delayed).
                last_delivered = self._delivered.get(partition_key, -1)
                self._advance_committed(
                    partition_key, min(next_offset - 1, last_delivered)
                )

    def assign(
        self,
        partitions: Sequence[Partition],
        consumer: str | None = None,
    ) -> None:
        """Give ``consumer`` ownership of partitions and resume their delivery."""
        owner = self._consumer if consumer is None else consumer
        if not isinstance(owner, str) or not owner:
            raise ValueError("consumer must be a non-empty str")
        for partition_key in partitions:
            self._owners[partition_key] = owner
            self._paused.discard(partition_key)
            self._members.add(owner)
            self._reset_cursor(partition_key)
        self._generation += 1

    def revoke(
        self,
        partitions: Sequence[Partition],
        consumer: str | None = None,
    ) -> None:
        """Pause delivery for partitions revoked from ``consumer``."""
        owner = self._consumer if consumer is None else consumer
        for partition_key in partitions:
            current = self._owners.get(partition_key)
            if current is not None and current != owner:
                continue
            self._owners.pop(partition_key, None)
            self._paused.add(partition_key)

    def lost(
        self,
        partitions: Sequence[Partition],
        consumer: str | None = None,
    ) -> None:
        """Revoke partitions and drop the consumer from the group."""
        owner = self._consumer if consumer is None else consumer
        self.revoke(partitions, owner)
        self._members.discard(owner)
        self._generation += 1

    def commit(self, partition_key: Partition, last_offset: int) -> None:
        """Record the last consumed offset for one partition; never decreases."""
        topic, partition = partition_key
        if not isinstance(topic, str) or not topic:
            raise ValueError("topic must be a non-empty str")
        if isinstance(partition, bool) or not isinstance(partition, int):
            raise ValueError("partition must be an int")
        self._advance_committed(partition_key, _as_int(last_offset, "last_offset"))

    def commit_partition_numbers(
        self,
        offsets: Mapping[int, int],
        *,
        topic: str | None = None,
    ) -> None:
        """Record reference-pipeline commits, which only name partition numbers."""
        resolved = self._resolve_topic(topic)
        for partition, offset in offsets.items():
            if isinstance(partition, bool) or not isinstance(partition, int):
                raise ValueError("commit partition must be an int")
            self._advance_committed(
                (resolved, partition), _as_int(offset, "commit offset")
            )

    def committed_offset(self, topic: str, partition: int) -> int:
        """Last committed offset for a partition, or ``-1`` when none was seen."""
        return self._committed.get((topic, partition), -1)

    def owner(self, topic: str, partition: int) -> str | None:
        """The consumer that owns a partition at the model's current time."""
        partition_key = (topic, partition)
        if self._implicit_assignment:
            return self._consumer if partition_key in self._records else None
        if partition_key in self._paused:
            return None
        return self._owners.get(partition_key)

    def is_paused(self, topic: str, partition: int) -> bool:
        """Whether a partition is currently revoked or otherwise undeliverable."""
        return (topic, partition) in self._paused or self.owner(topic, partition) is None

    def set_broker_alive(self, alive: bool) -> None:
        """Pause or resume all delivery as the broker node is killed/restarted."""
        self._broker_alive = bool(alive)

    def next_record(self, consumer: str | None = None) -> BrokerRecord | None:
        """Return the next servable record for ``consumer`` at the current time."""
        if not self._broker_alive:
            return None
        owner = self._consumer if consumer is None else consumer
        best: BrokerRecord | None = None
        for partition_key, records in self._records.items():
            if self.owner(*partition_key) != owner:
                continue
            cursor = self._next_cursor(partition_key)
            if cursor >= len(records):
                continue
            record = records[cursor]
            if record.t_ns > self._now_ns:
                continue
            if best is None or (record.t_ns, record.seq) < (best.t_ns, best.seq):
                best = record
        return best

    def mark_delivered(self, record: BrokerRecord) -> None:
        """Advance the per-partition cursor past a delivered record."""
        partition_key = record.partition_key
        records = self._records.get(partition_key)
        if not records:
            return
        cursor = self._cursors.get(partition_key, 0)
        while cursor < len(records) and records[cursor].offset <= record.offset:
            cursor += 1
        self._cursors[partition_key] = max(self._cursors.get(partition_key, 0), cursor)
        self._delivered[partition_key] = max(
            self._delivered.get(partition_key, -1), record.offset
        )

    def restart_consumer(self, consumer: str | None = None) -> None:
        """Resume every assigned partition at its last committed offset."""
        owner = self._consumer if consumer is None else consumer
        for partition_key in self._records:
            if self.owner(*partition_key) == owner:
                self._reset_cursor(partition_key)

    def next_wake_ns(self, consumer: str | None = None) -> int | None:
        """When the model could next have something to serve, or ``None``."""
        if not self._broker_alive:
            return None
        owner = self._consumer if consumer is None else consumer
        candidates: list[int] = []
        if self._event_index < len(self._events):
            event_time = self._events[self._event_index].t_ns
            if event_time > self._now_ns:
                candidates.append(event_time)
        for partition_key, records in self._records.items():
            if self.owner(*partition_key) != owner:
                continue
            cursor = self._next_cursor(partition_key)
            if cursor >= len(records):
                continue
            record_time = records[cursor].t_ns
            candidates.append(max(record_time, self._now_ns))
        return min(candidates) if candidates else None

    def deliveries(self, *, stream: str = "kafka") -> tuple[TapeDelivery, ...]:
        """Synthesise the flat delivery view used by tape projectors."""
        ordered = sorted(
            (record for records in self._records.values() for record in records),
            key=lambda record: record.seq,
        )
        return tuple(
            TapeDelivery(
                seq=index,
                t_ns=record.t_ns,
                stream=stream,
                payload=record.payload,
            )
            for index, record in enumerate(ordered)
        )

    def _reset_cursor(self, partition_key: Partition) -> None:
        records = self._records.get(partition_key)
        if not records:
            self._cursors[partition_key] = 0
            return
        offsets = self._offsets[partition_key]
        # ``committed`` is the last consumed offset; the next record is greater.
        self._cursors[partition_key] = bisect_right(
            offsets, self._committed.get(partition_key, -1)
        )

    def _next_cursor(self, partition_key: Partition) -> int:
        records = self._records.get(partition_key)
        if not records:
            return 0
        cursor = self._cursors.get(partition_key, 0)
        committed = self._committed.get(partition_key, -1)
        while cursor < len(records) and records[cursor].offset <= committed:
            cursor += 1
        self._cursors[partition_key] = cursor
        return cursor

    def _advance_committed(self, partition_key: Partition, last_offset: int) -> None:
        previous = self._committed.get(partition_key, -1)
        if last_offset > previous:
            self._committed[partition_key] = last_offset

    def _resolve_topic(self, topic: str | None) -> str:
        if topic is not None:
            return topic
        if self._default_topic is not None:
            return self._default_topic
        topics = sorted({topic_name for topic_name, _ in self._records})
        if len(topics) == 1:
            return topics[0]
        raise KafkaBrokerError("commit is ambiguous across multiple topics")


def tape_has_broker_events(tape: Tape) -> bool:
    """Whether a v2 tape carries Kafka poll or rebalance events."""
    return tape.version == 2 and any(
        event.op in {"assign", "revoke", "lost", "poll"} for event in tape.events
    )
