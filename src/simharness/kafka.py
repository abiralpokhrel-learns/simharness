"""Shadow recording for Kafka clients.

A shadow recorder observes a real Kafka client without virtualising it: every
poll result, offset commit, rebalance callback, produce ack and error is written
to a v2 interaction tape. The tape records the client configuration and the
explicit nondeterminism inventory so completeness can be assessed and replayed.

Nothing in this module imports ``confluent_kafka`` at module load time. The real
adapter is optional; the recorder itself works with any object implementing the
small protocols below, which is how the test suite uses a deterministic fake.
"""

from __future__ import annotations

import contextlib
import importlib
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Any, Protocol, cast

from simharness.tape import TAPE_VERSION_V2, Tape, TapeError, TapeWriter
from simharness.trace import canonical_json

KAFKA_NONDETERMINISM: tuple[str, ...] = (
    "wall_clock",
    "broker_assignment",
    "poll_batch_boundaries",
    "offset_commit_acks",
    "produce_acks",
    "client_errors",
    "rebalance_callbacks",
)

_SECRET_MARKERS = ("password", "secret", "token", "credential", "sasl.username")
_IGNORED_CONFIG = frozenset(
    {"sasl.password", "ssl.key.password", "ssl.keystore.password", "ssl.truststore.password"}
)
_SHADOW_OPS = frozenset(
    {
        "subscribe",
        "assign",
        "revoke",
        "lost",
        "poll",
        "poll_error",
        "commit",
        "commit_error",
        "produce_send",
        "produce_ack",
        "produce_error",
        "flush",
        "close",
    }
)


class KafkaTapeError(TapeError):
    """A Kafka interaction tape is structurally incomplete or inconsistent."""


class KafkaConsumerLike(Protocol):
    def subscribe(
        self,
        topics: Sequence[str],
        *,
        on_assign: Callable[[object, Sequence[object]], None] | None = None,
        on_revoke: Callable[[object, Sequence[object]], None] | None = None,
        on_lost: Callable[[object, Sequence[object]], None] | None = None,
    ) -> None: ...

    def poll(self, timeout: float) -> object | None: ...

    def commit(
        self,
        offsets: Sequence[object] | None = None,
        asynchronous: bool = True,
    ) -> object: ...

    def assignment(self) -> Sequence[object]: ...

    def close(self) -> None: ...


class KafkaProducerLike(Protocol):
    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        on_delivery: Callable[[object | None, object | None], None] | None = None,
    ) -> None: ...

    def flush(self, timeout: float = -1) -> int: ...


class KafkaMessageLike(Protocol):
    def topic(self) -> str: ...

    def partition(self) -> int: ...

    def offset(self) -> int: ...

    def key(self) -> bytes | None: ...

    def value(self) -> bytes | None: ...

    def timestamp(self) -> tuple[int, int]: ...

    def headers(self) -> list[tuple[str, bytes | None]] | None: ...

    def error(self) -> object | None: ...


def sanitize_config(config: Mapping[str, object]) -> dict[str, Any]:
    """Copy a client config without secrets and without non-JSON values."""
    cleaned: dict[str, Any] = {}
    for key in sorted(config):
        value = config[key]
        lowered = key.lower()
        if key in _IGNORED_CONFIG or any(marker in lowered for marker in _SECRET_MARKERS):
            cleaned[key] = "<redacted>"
        elif isinstance(value, bool | int | str) or value is None:
            cleaned[key] = value
        else:
            cleaned[key] = str(value)
    return cleaned


def _b64(value: bytes | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, bytes):
        raise TypeError("Kafka key/value must be bytes or None")
    import base64

    return base64.b64encode(value).decode("ascii")


def _error_json(error: object) -> dict[str, Any]:
    message = getattr(error, "str", None)
    text = str(message()) if callable(message) else str(error)
    code = getattr(error, "code", None)
    fatal = getattr(error, "fatal", None)
    return {
        "type": type(error).__name__,
        "message": text,
        "code": int(code()) if callable(code) else None,
        "fatal": bool(fatal()) if callable(fatal) else None,
    }


def encode_partition(value: object) -> dict[str, Any]:
    """Encode a ``TopicPartition``-like object (or mapping) as JSON."""
    if isinstance(value, Mapping):
        topic = value.get("topic")
        partition = value.get("partition")
        offset = value.get("offset")
    else:
        topic = getattr(value, "topic", None)
        partition = getattr(value, "partition", None)
        offset = getattr(value, "offset", None)
    if not isinstance(topic, str) or not topic:
        raise TypeError("partition topic must be a non-empty str")
    if isinstance(partition, bool) or not isinstance(partition, int):
        raise TypeError("partition number must be an int")
    if offset is not None and (isinstance(offset, bool) or not isinstance(offset, int)):
        raise TypeError("partition offset must be an int or None")
    return {"topic": topic, "partition": partition, "offset": offset}


def _encode_partitions(values: Sequence[object]) -> list[dict[str, Any]]:
    return [encode_partition(value) for value in values]


def encode_message(message: KafkaMessageLike) -> dict[str, Any]:
    """Encode a Kafka message's records without losing bytes."""
    timestamp = message.timestamp()
    timestamp_json = (
        [timestamp[0], timestamp[1]]
        if isinstance(timestamp, tuple) and len(timestamp) == 2
        else None
    )
    headers = message.headers()
    header_json = (
        None
        if headers is None
        else [[name, _b64(value)] for name, value in headers]
    )
    return {
        "topic": message.topic(),
        "partition": message.partition(),
        "offset": message.offset(),
        "key": _b64(message.key()),
        "value": _b64(message.value()),
        "timestamp": timestamp_json,
        "headers": header_json,
    }


class ShadowKafkaConsumer:
    """Wrap a Kafka consumer and log every interaction to a v2 tape."""

    def __init__(
        self,
        inner: KafkaConsumerLike,
        writer: TapeWriter,
        *,
        clock: Callable[[], int] = time.perf_counter_ns,
        record_empty_polls: bool = True,
    ) -> None:
        if writer.stream is not None:
            raise ValueError("shadow recording requires an event tape (stream=None)")
        self._inner = inner
        self._writer = writer
        self._clock = clock
        self._start_ns = clock()
        self._record_empty_polls = record_empty_polls

    def now_ns(self) -> int:
        return max(0, self._clock() - self._start_ns)

    def subscribe(
        self,
        topics: Sequence[str],
        *,
        on_assign: Callable[[object, Sequence[object]], None] | None = None,
        on_revoke: Callable[[object, Sequence[object]], None] | None = None,
        on_lost: Callable[[object, Sequence[object]], None] | None = None,
    ) -> None:
        self._writer.event(self.now_ns(), "subscribe", {"topics": list(topics)})

        def wrap_assign(
            consumer: object, partitions: Sequence[object]
        ) -> None:
            self._writer.event(
                self.now_ns(), "assign", {"partitions": _encode_partitions(partitions)}
            )
            if on_assign is not None:
                on_assign(consumer, partitions)

        def wrap_revoke(
            consumer: object, partitions: Sequence[object]
        ) -> None:
            self._writer.event(
                self.now_ns(), "revoke", {"partitions": _encode_partitions(partitions)}
            )
            if on_revoke is not None:
                on_revoke(consumer, partitions)

        def wrap_lost(
            consumer: object, partitions: Sequence[object]
        ) -> None:
            self._writer.event(
                self.now_ns(), "lost", {"partitions": _encode_partitions(partitions)}
            )
            if on_lost is not None:
                on_lost(consumer, partitions)

        self._inner.subscribe(
            topics,
            on_assign=wrap_assign,
            on_revoke=wrap_revoke,
            on_lost=wrap_lost,
        )

    def poll(self, timeout: float) -> object | None:
        message = self._inner.poll(timeout)
        timeout_ms = int(timeout * 1000)
        if message is None:
            if self._record_empty_polls:
                self._writer.event(
                    self.now_ns(), "poll", {"timeout_ms": timeout_ms, "records": []}
                )
            return None
        error = getattr(message, "error", lambda: None)()
        if error is not None:
            self._writer.event(
                self.now_ns(),
                "poll_error",
                {"timeout_ms": timeout_ms, "error": _error_json(error)},
            )
            return message
        self._writer.event(
            self.now_ns(),
            "poll",
            {"timeout_ms": timeout_ms, "records": [encode_message(_as_message(message))]},
        )
        return message

    def commit(
        self,
        offsets: Sequence[object] | None = None,
        asynchronous: bool = True,
    ) -> object:
        requested = None if offsets is None else _encode_partitions(offsets)
        try:
            result = self._inner.commit(offsets=offsets, asynchronous=asynchronous)
        except Exception as exc:
            self._writer.event(
                self.now_ns(),
                "commit_error",
                {"offsets": requested, "asynchronous": asynchronous, "error": _error_json(exc)},
            )
            raise
        encoded_result = (
            None if result is None else _encode_partitions(cast(Sequence[object], result))
        )
        self._writer.event(
            self.now_ns(),
            "commit",
            {
                "offsets": requested,
                "asynchronous": asynchronous,
                "result": encoded_result,
            },
        )
        return result

    def assignment(self) -> Sequence[object]:
        return self._inner.assignment()

    def close(self) -> None:
        try:
            self._inner.close()
        finally:
            self._writer.event(self.now_ns(), "close", {})


class ShadowKafkaProducer:
    """Wrap a Kafka producer and log sends, acks and flush results."""

    def __init__(
        self,
        inner: KafkaProducerLike,
        writer: TapeWriter,
        *,
        clock: Callable[[], int] = time.perf_counter_ns,
    ) -> None:
        if writer.stream is not None:
            raise ValueError("shadow recording requires an event tape (stream=None)")
        self._inner = inner
        self._writer = writer
        self._clock = clock
        self._start_ns = clock()

    def now_ns(self) -> int:
        return max(0, self._clock() - self._start_ns)

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        on_delivery: Callable[[object | None, object | None], None] | None = None,
    ) -> None:
        at_ns = self.now_ns()
        self._writer.event(
            at_ns,
            "produce_send",
            {"topic": topic, "key": _b64(key), "value": _b64(value)},
        )

        def ack(error: object | None, message: object | None) -> None:
            self._writer.event(
                self.now_ns(),
                "produce_ack",
                {
                    "error": None if error is None else _error_json(error),
                    "message": None
                    if message is None
                    else encode_message(_as_message(message)),
                },
            )
            if on_delivery is not None:
                on_delivery(error, message)

        try:
            self._inner.produce(topic, value=value, key=key, on_delivery=ack)
        except Exception as exc:
            self._writer.event(
                at_ns, "produce_error", {"topic": topic, "error": _error_json(exc)}
            )
            raise

    def flush(self, timeout: float = -1) -> int:
        remaining = self._inner.flush(timeout)
        self._writer.event(self.now_ns(), "flush", {"remaining": int(remaining)})
        return remaining


def _as_message(value: object) -> KafkaMessageLike:
    if not hasattr(value, "topic"):
        raise TypeError("Kafka delivery callback did not receive a message")
    return value  # type: ignore[return-value]


@dataclass(frozen=True)
class KafkaTapeSummary:
    """Structural summary of a shadow tape."""

    events: int
    polls: int
    records: int
    commits: int
    produce_acks: int
    partitions: tuple[str, ...]
    digest: str


def verify_shadow_tape(tape: Tape) -> KafkaTapeSummary:
    """Validate that a shadow tape is complete and internally consistent."""
    if tape.version != 2 or tape.stream is not None:
        raise KafkaTapeError("not a Kafka interaction tape")
    if not tape.nondeterminism:
        raise KafkaTapeError("tape lacks a nondeterminism inventory")
    events = tape.events
    if not events:
        raise KafkaTapeError("tape has no events")
    if events[-1].op != "close":
        raise KafkaTapeError("tape does not end with a close event")

    polls = 0
    records = 0
    commits = 0
    produce_acks = 0
    polled: dict[tuple[str, int], int] = {}
    committed: dict[tuple[str, int], int] = {}
    produced: dict[tuple[str, int], int] = {}
    topics: set[str] = set()
    closed = False

    for event in events:
        if closed:
            raise KafkaTapeError(f"event {event.seq}: record after close")
        if event.op not in _SHADOW_OPS:
            raise KafkaTapeError(f"event {event.seq}: unknown shadow op {event.op!r}")
        if event.op == "poll":
            polls += 1
            for record in _records(event):
                key = _record_key(record, event.seq)
                last = polled.get(key, -1)
                if record["offset"] <= last:
                    raise KafkaTapeError(
                        f"event {event.seq}: polled offset went backwards for {key}"
                    )
                polled[key] = record["offset"]
                topics.add(key[0])
                records += 1
        elif event.op == "commit":
            commits += 1
            _monotonic_offsets(event, committed, kind="commit", topics=topics)
        elif event.op == "produce_ack":
            produce_acks += 1
            message = event.data.get("message")
            if message is not None:
                key = _record_key(message, event.seq)
                offset = message["offset"]
                if offset < 0:
                    continue
                last = produced.get(key, -1)
                if offset <= last:
                    raise KafkaTapeError(
                        f"event {event.seq}: produce offset went backwards for {key}"
                    )
                produced[key] = offset
                topics.add(key[0])
        elif event.op in {"assign", "revoke", "lost"}:
            partitions = event.data.get("partitions")
            if not isinstance(partitions, list):
                raise KafkaTapeError(f"event {event.seq}: {event.op} needs partitions")
        elif event.op == "subscribe":
            subscribed = event.data.get("topics")
            if not isinstance(subscribed, list) or not all(
                isinstance(topic, str) and topic for topic in subscribed
            ):
                raise KafkaTapeError(f"event {event.seq}: subscribe needs topics")
            topics.update(subscribed)
        elif event.op == "close":
            closed = True

    if not closed:
        raise KafkaTapeError("tape missing close event")
    digest = sha256(
        canonical_json([{"op": event.op, "data": event.data} for event in events]).encode(
            "ascii"
        )
    ).hexdigest()
    return KafkaTapeSummary(
        events=len(events),
        polls=polls,
        records=records,
        commits=commits,
        produce_acks=produce_acks,
        partitions=tuple(sorted(topics)),
        digest=digest,
    )


def _records(event: Any) -> list[dict[str, Any]]:
    records = event.data.get("records")
    if not isinstance(records, list) or not all(isinstance(item, dict) for item in records):
        raise KafkaTapeError(f"event {event.seq}: poll records must be a list of objects")
    return records


def _record_key(record: Mapping[str, Any], seq: int) -> tuple[str, int]:
    topic = record.get("topic")
    partition = record.get("partition")
    offset = record.get("offset")
    if not isinstance(topic, str) or not topic:
        raise KafkaTapeError(f"event {seq}: record topic must be a non-empty str")
    if isinstance(partition, bool) or not isinstance(partition, int):
        raise KafkaTapeError(f"event {seq}: record partition must be an int")
    if isinstance(offset, bool) or not isinstance(offset, int):
        raise KafkaTapeError(f"event {seq}: record offset must be an int")
    return topic, partition


def _monotonic_offsets(
    event: Any,
    seen: dict[tuple[str, int], int],
    *,
    kind: str,
    topics: set[str],
) -> None:
    offsets = event.data.get("result")
    if offsets is None:
        offsets = event.data.get("offsets")
    if offsets is None:
        return
    if not isinstance(offsets, list) or not all(isinstance(item, dict) for item in offsets):
        raise KafkaTapeError(f"event {event.seq}: {kind} offsets must be a list")
    for item in offsets:
        topic, partition, offset = _partition_fields(item, event.seq)
        key = (topic, partition)
        if offset is not None and offset >= 0:
            if offset < seen.get(key, -1):
                raise KafkaTapeError(
                    f"event {event.seq}: {kind} offset went backwards for {key}"
                )
            seen[key] = offset
            topics.add(topic)


def _partition_fields(item: Mapping[str, Any], seq: int) -> tuple[str, int, int | None]:
    topic = item.get("topic")
    partition = item.get("partition")
    offset = item.get("offset")
    if not isinstance(topic, str) or not topic:
        raise KafkaTapeError(f"event {seq}: partition topic must be a non-empty str")
    if isinstance(partition, bool) or not isinstance(partition, int):
        raise KafkaTapeError(f"event {seq}: partition number must be an int")
    if offset is not None and (isinstance(offset, bool) or not isinstance(offset, int)):
        raise KafkaTapeError(f"event {seq}: partition offset must be an int or None")
    return topic, partition, offset


class ConfluentKafkaConsumer:
    """Thin adapter over ``confluent_kafka.Consumer``."""

    def __init__(self, config: Mapping[str, object]) -> None:
        module = _confluent()
        self.config = sanitize_config(config)
        self._inner: Any = module.Consumer(dict(config))

    def subscribe(
        self,
        topics: Sequence[str],
        *,
        on_assign: Callable[[object, Sequence[object]], None] | None = None,
        on_revoke: Callable[[object, Sequence[object]], None] | None = None,
        on_lost: Callable[[object, Sequence[object]], None] | None = None,
    ) -> None:
        self._inner.subscribe(
            list(topics),
            on_assign=on_assign,
            on_revoke=on_revoke,
            on_lost=on_lost,
        )

    def poll(self, timeout: float) -> KafkaMessageLike | None:
        return self._inner.poll(timeout)  # type: ignore[no-any-return]

    def commit(
        self,
        offsets: Sequence[object] | None = None,
        asynchronous: bool = True,
    ) -> object:
        return self._inner.commit(
            offsets=None if offsets is None else list(offsets),
            asynchronous=asynchronous,
        )

    def assignment(self) -> Sequence[object]:
        return self._inner.assignment()  # type: ignore[no-any-return]

    def close(self) -> None:
        self._inner.close()


class ConfluentKafkaProducer:
    """Thin adapter over ``confluent_kafka.Producer``."""

    def __init__(self, config: Mapping[str, object]) -> None:
        module = _confluent()
        self.config = sanitize_config(config)
        self._inner: Any = module.Producer(dict(config))

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        on_delivery: Callable[[object | None, object | None], None] | None = None,
    ) -> None:
        self._inner.produce(topic, value=value, key=key, on_delivery=on_delivery)

    def flush(self, timeout: float = -1) -> int:
        return int(self._inner.flush(timeout))


def _confluent() -> Any:
    try:
        return importlib.import_module("confluent_kafka")
    except ImportError as exc:
        raise RuntimeError(
            "the Kafka adapter requires the optional dependency: "
            'pip install "simharness[kafka]"'
        ) from exc


def kafka_tape_writer(
    path: str | Path,
    *,
    program: str,
    config: Mapping[str, object],
    meta: dict[str, Any] | None = None,
) -> TapeWriter:
    """Create the event tape a shadow recorder writes into."""
    return TapeWriter(
        path,
        program=program,
        stream=None,
        meta=meta,
        config=sanitize_config(config),
        nondeterminism=KAFKA_NONDETERMINISM,
    )


def record_kafka_topic(
    *,
    brokers: str,
    topic: str,
    group: str,
    out: str | Path,
    max_polls: int = 100,
    timeout_ms: int = 500,
    commit_every: int = 10,
    from_beginning: bool = True,
    options: Mapping[str, object] | None = None,
) -> tuple[Tape, int]:
    """Run a real shadow consumer and record its interactions into a tape."""
    if max_polls <= 0:
        raise ValueError("max_polls must be positive")
    if timeout_ms <= 0:
        raise ValueError("timeout_ms must be positive")
    if commit_every < 0:
        raise ValueError("commit_every must be non-negative")
    config: dict[str, object] = {
        "bootstrap.servers": brokers,
        "group.id": group,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest" if from_beginning else "latest",
    }
    if options is not None:
        config.update(options)
    consumer = ConfluentKafkaConsumer(config)
    writer = kafka_tape_writer(
        out,
        program=f"kafka-shadow:{topic}",
        config=config,
        meta={"topic": topic, "group": group, "mode": "shadow"},
    )
    shadow = ShadowKafkaConsumer(consumer, writer)
    succeeded = False
    records = 0
    try:
        shadow.subscribe([topic])
        polls = 0
        while polls < max_polls:
            message = shadow.poll(timeout_ms / 1000)
            polls += 1
            if message is not None and getattr(message, "error", lambda: None)() is None:
                records += 1
            if commit_every and polls % commit_every == 0:
                _commit_safely(shadow)
        _commit_safely(shadow)
        succeeded = True
    finally:
        with contextlib.suppress(Exception):
            shadow.close()
        if succeeded:
            writer.close()
        else:
            writer.abort()
    return Tape.load(out), records


def _commit_safely(shadow: ShadowKafkaConsumer) -> None:
    with contextlib.suppress(Exception):
        shadow.commit(asynchronous=False)


def verify_kafka_tape_path(path: str | Path) -> KafkaTapeSummary:
    tape = Tape.load(path)
    if tape.version != TAPE_VERSION_V2:
        raise KafkaTapeError("tape is not a v2 interaction tape")
    return verify_shadow_tape(tape)
