"""IO ports for a recorded queue-consumer pipeline.

A pipeline program is a coroutine that talks to the outside world only through
a :class:`ConsumerIO`. In production the port is backed by real clients and a
:class:`~simharness.record.RecordingIO` wrapper captures every delivery; in the
simulator the same program runs against a tape-backed port.

Programs must not call real time, sockets or files directly: those calls are
blocked by the runtime guards and would break replay.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol


class EndOfStream(Exception):  # noqa: N818 - name fixed by the port contract
    """Raised by :meth:`ConsumerIO.receive` when the input stream is closed."""


@dataclass(frozen=True)
class Delivery:
    """One batch delivered to the consumer.

    ``cursor`` is an opaque, monotonically increasing position used to commit
    progress. The recorder stores only ``payload`` and timing; the replay
    backend assigns the same cursor from the delivery sequence.
    """

    cursor: int
    stream: str
    payload: bytes
    received_ns: int


class ConsumerIO(Protocol):
    """Everything a queue consumer may do, with no direct access to real IO."""

    def now_ns(self) -> int:
        """Current time in nanoseconds (virtual in replay, real while recording)."""
        ...

    async def sleep(self, ns: int) -> None:
        """Yield for ``ns`` nanoseconds."""
        ...

    async def receive(self) -> Delivery:
        """Wait for the next delivery or raise :class:`EndOfStream`."""
        ...

    async def commit(self, cursor: int, offsets: Mapping[int, int]) -> None:
        """Durably record that everything up to ``cursor`` is processed."""
        ...

    async def read(self, path: str) -> bytes:
        """Read a sink file."""
        ...

    async def write(self, path: str, data: bytes) -> None:
        """Replace a sink file."""
        ...

    async def append(self, path: str, data: bytes) -> None:
        """Append to a sink file."""
        ...

    async def fsync(self, path: str) -> None:
        """Make a sink file's pending writes durable."""
        ...

    async def checkpoint(self, key: str, value: bytes) -> None:
        """Durably store one key/value checkpoint that survives a restart."""
        ...

    async def restore(self, key: str) -> bytes | None:
        """Return a checkpoint's bytes, or ``None`` when it was never written."""
        ...


class PipelineProgram(Protocol):
    """A pipeline that can run against any :class:`ConsumerIO`."""

    name: str

    async def run(self, io: ConsumerIO) -> None:
        """Consume until :class:`EndOfStream` or the task is cancelled."""
        ...
