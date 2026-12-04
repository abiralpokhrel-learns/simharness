"""Portable queue-consumer pipeline used by record/replay demos.

The program talks only to :class:`simharness.ports.ConsumerIO`. In production the
port is backed by real clients; in the simulator it is backed by a tape. The
same class, transform and journal format run in both.
"""

from __future__ import annotations

import json
from typing import Any

from consumer_sink.model import SinkRow, SourceRow, parse_source_rows, transform_row
from consumer_sink.store import SinkStore
from simharness.ports import ConsumerIO, EndOfStream
from simharness.tape import Tape
from simharness.taped import TapeIO
from simharness.trace import canonical_json
from simharness.world import World

VARIANTS = (
    "correct",
    "commit_before_write",
    "non_idempotent_write",
    "no_fsync_sink",
)
JOURNAL_PATH = "/sink/journal"
STARTUP_DELAY_NS = 1_000_000
WRITE_RETRY_NS = 1_000_000
PROGRAM_REF = "taped_consumer.program:TapedConsumer"
PROJECTOR_REF = "taped_consumer.program:TapedConsumerProjector"


def encode_batch(rows: list[SourceRow]) -> bytes:
    """Encode one delivery payload canonically."""
    return canonical_json({"rows": rows}).encode("utf-8")


def decode_batch(payload: bytes) -> list[SourceRow]:
    """Decode and validate one delivery payload."""
    try:
        decoded = json.loads(payload)
    except (ValueError, UnicodeDecodeError) as exc:
        raise ValueError(f"invalid batch payload: {exc}") from exc
    if not isinstance(decoded, dict):
        raise ValueError("batch payload must be a JSON object")
    return parse_source_rows(decoded.get("rows"))


def commit_offsets(rows: list[SourceRow]) -> dict[int, int]:
    """Highest offset per partition in a batch."""
    offsets: dict[int, int] = {}
    for row in rows:
        offsets[row["partition"]] = max(offsets.get(row["partition"], -1), row["offset"])
    return dict(sorted(offsets.items()))


class TapedConsumer:
    """A queue consumer with optional planted durability bugs."""

    name = "taped_consumer"

    def __init__(self, bug: str = "correct") -> None:
        if bug not in VARIANTS:
            raise ValueError(f"unknown bug variant: {bug!r}")
        self.bug = bug
        self.sink_mode = "append" if bug == "non_idempotent_write" else "upsert"
        self.fsync_sink = bug != "no_fsync_sink"
        self.commit_before_write = bug == "commit_before_write"
        self._store = SinkStore(self.sink_mode)

    async def run(self, io: ConsumerIO) -> None:
        # A short startup pause makes fault injection reproducible: an injected
        # stall/fail_write scheduled at t=0 is applied before the first write.
        await io.sleep(STARTUP_DELAY_NS)
        while True:
            try:
                delivery = await io.receive()
            except EndOfStream:
                return
            rows = decode_batch(delivery.payload)
            batch = [transform_row(row) for row in rows]
            offsets = commit_offsets(rows)
            if self.commit_before_write:
                await io.commit(delivery.cursor, offsets)
                await self._write_batch(io, batch)
            else:
                await self._write_batch(io, batch)
                await io.commit(delivery.cursor, offsets)

    async def _write_batch(self, io: ConsumerIO, batch: list[SinkRow]) -> None:
        data = self._store.batch_entry(batch)
        while True:
            try:
                await io.append(JOURNAL_PATH, data)
                if self.fsync_sink:
                    await io.fsync(JOURNAL_PATH)
                return
            except OSError:
                await io.sleep(WRITE_RETRY_NS)


class TapedConsumerProjector:
    """Project source rows, sink rows and commits for the standard invariants."""

    def __call__(self, tape: Tape, io: TapeIO, world: World) -> dict[str, Any]:
        source: list[dict[str, Any]] = []
        seen: set[tuple[int, int]] = set()
        for delivery in tape.deliveries:
            for row in decode_batch(delivery.payload):
                key = (row["partition"], row["offset"])
                if key in seen:
                    continue
                seen.add(key)
                source.append(dict(row))
        node = world.nodes[io.node.name]
        data = node.disk.snapshot().get(JOURNAL_PATH, b"")
        store = SinkStore()
        store.load(data)
        return {
            "source": source,
            "sink": [dict(row) for row in store.rows],
            "commits": io.commits(),
        }
