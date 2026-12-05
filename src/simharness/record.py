"""Recording SDK: wrap a live IO port and stream its deliveries to a tape.

Recording is production-side code. It runs outside ``sim_guards`` and may use
real clients, files and time; the program it drives still only sees
:class:`~simharness.ports.ConsumerIO`.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

from simharness.checkpoints import (
    atomic_write_bytes,
    checkpoint_directory,
    checkpoint_file,
    read_checkpoint,
)
from simharness.ports import ConsumerIO, Delivery, PipelineProgram
from simharness.tape import Tape, TapeWriter


class RecordingIO:
    """A ``ConsumerIO`` proxy that records every delivery it returns."""

    def __init__(
        self,
        inner: ConsumerIO,
        writer: TapeWriter,
        *,
        checkpoint_dir: str | Path | None = None,
    ) -> None:
        self._inner = inner
        self._writer = writer
        self._start_ns = inner.now_ns()
        self._checkpoint_dir = (
            checkpoint_directory(writer.path)
            if checkpoint_dir is None
            else Path(checkpoint_dir)
        )

    @property
    def checkpoint_dir(self) -> Path:
        """Directory that holds this recording's durable checkpoints."""
        return self._checkpoint_dir

    def now_ns(self) -> int:
        return self._inner.now_ns()

    async def sleep(self, ns: int) -> None:
        await self._inner.sleep(ns)

    async def receive(self) -> Delivery:
        delivery = await self._inner.receive()
        offset = delivery.received_ns - self._start_ns
        self._writer.append(max(0, offset), delivery.payload)
        return delivery

    async def commit(self, cursor: int, offsets: Mapping[int, int]) -> None:
        await self._inner.commit(cursor, offsets)

    async def read(self, path: str) -> bytes:
        return await self._inner.read(path)

    async def write(self, path: str, data: bytes) -> None:
        await self._inner.write(path, data)

    async def append(self, path: str, data: bytes) -> None:
        await self._inner.append(path, data)

    async def fsync(self, path: str) -> None:
        await self._inner.fsync(path)

    async def checkpoint(self, key: str, value: bytes) -> None:
        atomic_write_bytes(checkpoint_file(self._checkpoint_dir, key), value)

    async def restore(self, key: str) -> bytes | None:
        return read_checkpoint(checkpoint_file(self._checkpoint_dir, key))


async def record_program(
    program: PipelineProgram,
    inner: ConsumerIO,
    path: str | Path,
    *,
    program_ref: str,
    projector_ref: str | None = None,
    stream: str = "batches",
    meta: dict[str, Any] | None = None,
) -> Tape:
    """Run ``program`` against ``inner`` and return the tape it produced."""
    writer = TapeWriter(
        path,
        program=program_ref,
        projector=projector_ref,
        stream=stream,
        meta=meta,
    )
    recording = RecordingIO(inner, writer)
    try:
        await program.run(recording)
    except BaseException:
        writer.abort()
        raise
    writer.close()
    return Tape.load(path)
