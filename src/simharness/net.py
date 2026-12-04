"""Simulated network with latency, partitions, drops, delays and duplicates.

Delivery is non-blocking: ``send`` schedules a delivery task, which sleeps in virtual time
and then either delivers, drops, or delivers twice. Latency is drawn from the ``net`` RNG
stream, so jitter reorders messages deterministically for a given seed.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from simharness.loop import Queue, SimLoop

DEFAULT_LAT_MIN_NS = 1_000_000
DEFAULT_LAT_MAX_NS = 20_000_000


@dataclass(frozen=True)
class Message:
    """One network message, identified by ``src>dst#n``."""

    id: str
    src: str
    dst: str
    payload: bytes


def _require_count(value: object, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field} must be an int")
    if value <= 0:
        raise ValueError(f"{field} must be positive")
    return value


def _require_ns(value: object, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field} must be an int number of nanoseconds")
    if value < 0:
        raise ValueError(f"{field} must be non-negative")
    return value


class SimNet:
    """A deterministic in-memory network between named nodes."""

    def __init__(
        self,
        loop: SimLoop,
        *,
        lat_min_ns: int = DEFAULT_LAT_MIN_NS,
        lat_max_ns: int = DEFAULT_LAT_MAX_NS,
    ) -> None:
        _require_ns(lat_min_ns, "lat_min_ns")
        _require_ns(lat_max_ns, "lat_max_ns")
        if lat_max_ns < lat_min_ns:
            raise ValueError("lat_max_ns must be at least lat_min_ns")
        self._loop = loop
        self.lat_min_ns = lat_min_ns
        self.lat_max_ns = lat_max_ns
        self._message_seq = 0
        self._inboxes: dict[str, Queue[Message]] = {}
        self._alive: dict[str, bool] = {}
        self._partition: tuple[frozenset[str], frozenset[str]] | None = None
        self._drop_next: dict[tuple[str, str], int] = {}
        self._delay_next: dict[tuple[str, str], tuple[int, int]] = {}
        self._dup_next: dict[tuple[str, str], int] = {}

    def send(self, src: str, dst: str, payload: bytes) -> Message:
        """Send a message without blocking. Returns the scheduled message."""
        if not isinstance(payload, bytes):
            raise TypeError("payload must be bytes")
        message = Message(
            id=f"{src}>{dst}#{self._message_seq}",
            src=src,
            dst=dst,
            payload=payload,
        )
        self._message_seq += 1
        self._loop.log(
            "send",
            node=src,
            id=message.id,
            src=src,
            dst=dst,
            bytes=len(payload),
        )

        key = (src, dst)
        if self._take_drop(key):
            self._loop.log(
                "drop",
                node=src,
                id=message.id,
                src=src,
                dst=dst,
                reason="drop_next",
            )
            return message

        if not self._alive.get(dst, True):
            self._loop.log(
                "drop",
                node=src,
                id=message.id,
                src=src,
                dst=dst,
                reason="dead_node",
            )
            return message

        extra_ns = self._take_delay(key)
        latency = self._loop.rng("net").randint(self.lat_min_ns, self.lat_max_ns)
        delivery_ns = self._loop.now_ns + latency + extra_ns
        duplicate = self._take_duplicate(key)

        if duplicate:
            self._loop.log(
                "dup",
                node=src,
                id=message.id,
                src=src,
                dst=dst,
            )
        self._schedule_delivery(message, delivery_ns, suffix="")
        if duplicate:
            self._schedule_delivery(message, delivery_ns, suffix=":dup")
        return message

    async def recv(self, node: str) -> Message:
        """Wait for the next message addressed to a node."""
        return await self._inbox(node).get()

    def try_recv(self, node: str) -> Message | None:
        """Take the next queued message without blocking, or return None."""
        return self._inbox(node).try_get()

    def partition(self, group_a: Sequence[str], group_b: Sequence[str]) -> None:
        """Block deliveries between the two groups until healed."""
        set_a = frozenset(group_a)
        set_b = frozenset(group_b)
        if not set_a or not set_b:
            raise ValueError("partition groups must be non-empty")
        if set_a & set_b:
            raise ValueError("partition groups must not overlap")
        self._partition = (set_a, set_b)

    def heal(self) -> None:
        """Remove any active partition."""
        self._partition = None

    def drop_next(self, src: str, dst: str, count: int) -> None:
        """Drop the next ``count`` messages from src to dst."""
        self._drop_next[(src, dst)] = _require_count(count, "count")

    def delay_next(self, src: str, dst: str, extra_ns: int, count: int) -> None:
        """Add latency to the next ``count`` messages from src to dst."""
        _require_ns(extra_ns, "extra_ns")
        self._delay_next[(src, dst)] = (extra_ns, _require_count(count, "count"))

    def dup_next(self, src: str, dst: str, count: int) -> None:
        """Deliver the next ``count`` messages from src to dst twice."""
        self._dup_next[(src, dst)] = _require_count(count, "count")

    def kill(self, node: str) -> None:
        """Mark a node dead; new messages addressed to it are discarded."""
        self._alive[node] = False

    def restart(self, node: str) -> None:
        """Mark a node alive again."""
        self._alive[node] = True

    def is_alive(self, node: str) -> bool:
        return self._alive.get(node, True)

    def _inbox(self, node: str) -> Queue[Message]:
        inbox = self._inboxes.get(node)
        if inbox is None:
            inbox = Queue(self._loop)
            self._inboxes[node] = inbox
        return inbox

    def _take_drop(self, key: tuple[str, str]) -> bool:
        remaining = self._drop_next.get(key, 0)
        if remaining <= 0:
            return False
        self._drop_next[key] = remaining - 1
        return True

    def _take_delay(self, key: tuple[str, str]) -> int:
        entry = self._delay_next.get(key)
        if entry is None:
            return 0
        extra_ns, remaining = entry
        if remaining <= 0:
            return 0
        self._delay_next[key] = (extra_ns, remaining - 1)
        return extra_ns

    def _take_duplicate(self, key: tuple[str, str]) -> bool:
        remaining = self._dup_next.get(key, 0)
        if remaining <= 0:
            return False
        self._dup_next[key] = remaining - 1
        return True

    def _is_partitioned(self, src: str, dst: str) -> bool:
        if self._partition is None:
            return False
        group_a, group_b = self._partition
        return (src in group_a and dst in group_b) or (src in group_b and dst in group_a)

    def _schedule_delivery(self, message: Message, at_ns: int, *, suffix: str) -> None:
        async def deliver() -> None:
            delay = at_ns - self._loop.now_ns
            if delay > 0:
                await self._loop.sleep(delay)
            self._deliver(message)

        self._loop.spawn(
            deliver(),
            name=f"net:{message.id}{suffix}",
            node="",
        )

    def _deliver(self, message: Message) -> None:
        if not self.is_alive(message.dst):
            self._loop.log(
                "drop",
                node=message.src,
                id=message.id,
                src=message.src,
                dst=message.dst,
                reason="dead_node",
            )
            return
        if self._is_partitioned(message.src, message.dst):
            self._loop.log(
                "drop",
                node=message.src,
                id=message.id,
                src=message.src,
                dst=message.dst,
                reason="partition",
            )
            return
        self._loop.log(
            "deliver",
            node=message.dst,
            id=message.id,
            src=message.src,
            dst=message.dst,
        )
        self._inbox(message.dst).put(message)
