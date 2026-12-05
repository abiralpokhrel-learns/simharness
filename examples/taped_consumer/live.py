"""Local live adapter used to record real-time tapes without Kafka or Postgres.

This is a demonstration adapter, not a production client: it feeds batches from
memory with real asyncio jitter and writes the sink with real filesystem calls.
It exists so the record path can be exercised end to end with the same program
class the simulator replays.
"""

from __future__ import annotations

import asyncio
import os
import random
import tempfile
import time
from collections.abc import Mapping, Sequence
from pathlib import Path

from consumer_sink.model import (
    DEFAULT_BATCH_SIZE,
    DEFAULT_ROWS,
    PARTITIONS,
    SourceRow,
    make_source_rows,
)
from simharness.checkpoints import atomic_write_bytes, checkpoint_file, read_checkpoint
from simharness.ports import Delivery, EndOfStream
from simharness.record import record_program
from simharness.tape import Tape

from .program import (
    JOURNAL_PATH,
    PROGRAM_REF,
    PROJECTOR_REF,
    TapedConsumer,
    encode_batch,
)


class LiveConsumerIO:
    """A real-time ``ConsumerIO`` backed by asyncio and the local filesystem."""

    def __init__(
        self,
        source: Sequence[SourceRow],
        *,
        batch_size: int = DEFAULT_BATCH_SIZE,
        sink_dir: str | Path,
        jitter_ns: int = 2_000_000,
        seed: int | None = None,
    ) -> None:
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0:
            raise ValueError("batch_size must be a positive int")
        if isinstance(jitter_ns, bool) or not isinstance(jitter_ns, int) or jitter_ns < 0:
            raise ValueError("jitter_ns must be a non-negative int")
        rows = list(source)
        self._batches = [
            rows[start : start + batch_size] for start in range(0, len(rows), batch_size)
        ]
        self._queue: asyncio.Queue[bytes | None] = asyncio.Queue()
        self._sink_dir = Path(sink_dir)
        self._sink_dir.mkdir(parents=True, exist_ok=True)
        self._checkpoint_dir = self._sink_dir / "checkpoints"
        self._start_ns = time.perf_counter_ns()
        self._jitter_ns = jitter_ns
        self._rng = random.Random(seed)
        self._cursor = 0
        self._commits: list[dict[str, int]] = []
        self._producer: asyncio.Task[None] | None = None

    def start(self) -> None:
        """Schedule the broker producer on the current event loop."""
        if self._producer is not None:
            raise RuntimeError("live IO already started")
        self._producer = asyncio.create_task(self._produce())

    async def close(self) -> None:
        if self._producer is not None:
            await self._producer
            self._producer = None

    def now_ns(self) -> int:
        return time.perf_counter_ns()

    async def sleep(self, ns: int) -> None:
        if isinstance(ns, bool) or not isinstance(ns, int) or ns < 0:
            raise ValueError("ns must be a non-negative int")
        await asyncio.sleep(ns / 1_000_000_000)

    async def receive(self) -> Delivery:
        payload = await self._queue.get()
        if payload is None:
            raise EndOfStream
        delivery = Delivery(
            cursor=self._cursor,
            stream="batches",
            payload=payload,
            received_ns=time.perf_counter_ns(),
        )
        self._cursor += 1
        return delivery

    async def commit(self, cursor: int, offsets: Mapping[int, int]) -> None:
        if isinstance(cursor, bool) or not isinstance(cursor, int):
            raise TypeError("cursor must be an int")
        for partition, offset in offsets.items():
            if isinstance(partition, bool) or not isinstance(partition, int):
                raise TypeError("commit partition must be an int")
            if isinstance(offset, bool) or not isinstance(offset, int):
                raise TypeError("commit offset must be an int")
            self._commits.append({"partition": partition, "offset": offset})

    async def read(self, path: str) -> bytes:
        return self._file(path).read_bytes()

    async def write(self, path: str, data: bytes) -> None:
        target = self._file(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)

    async def append(self, path: str, data: bytes) -> None:
        target = self._file(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("ab") as handle:
            handle.write(data)

    async def fsync(self, path: str) -> None:
        target = self._file(path)
        with target.open("ab") as handle:
            handle.flush()
            os.fsync(handle.fileno())

    async def checkpoint(self, key: str, value: bytes) -> None:
        atomic_write_bytes(checkpoint_file(self._checkpoint_dir, key), value)

    async def restore(self, key: str) -> bytes | None:
        return read_checkpoint(checkpoint_file(self._checkpoint_dir, key))

    def commits(self) -> list[dict[str, int]]:
        return [dict(entry) for entry in self._commits]

    async def _produce(self) -> None:
        for batch in self._batches:
            if self._jitter_ns:
                await asyncio.sleep(self._rng.randrange(0, self._jitter_ns + 1) / 1e9)
            await self._queue.put(encode_batch(batch))
        await self._queue.put(None)

    def _file(self, path: str) -> Path:
        if path == JOURNAL_PATH:
            return self._sink_dir / "sink.journal"
        return self._sink_dir / path.lstrip("/").replace("/", "_")


def record_demo(
    out: str | Path,
    *,
    rows: int = DEFAULT_ROWS,
    batch_size: int = DEFAULT_BATCH_SIZE,
    jitter_ns: int = 2_000_000,
    bug: str = "correct",
    seed: int | None = None,
) -> Tape:
    """Run the ported consumer against the local live adapter and write a tape."""

    async def run() -> Tape:
        source = make_source_rows(rows, PARTITIONS)
        with tempfile.TemporaryDirectory(prefix="simharness-live-") as sink_dir:
            io = LiveConsumerIO(
                source,
                batch_size=batch_size,
                sink_dir=sink_dir,
                jitter_ns=jitter_ns,
                seed=seed,
            )
            io.start()
            try:
                return await record_program(
                    TapedConsumer(bug),
                    io,
                    out,
                    program_ref=PROGRAM_REF,
                    projector_ref=PROJECTOR_REF,
                    meta={
                        "rows": rows,
                        "partitions": PARTITIONS,
                        "batch_size": batch_size,
                        "source": "local-live-adapter",
                    },
                )
            finally:
                await io.close()

    return asyncio.run(run())
