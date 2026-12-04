"""Reference queue-consumer pipeline with four selectable bug variants.

Producer -> broker -> consumer -> sink. The broker durably logs rows and committed
offsets; the consumer transforms batches and writes the sink before committing. Every
request is retried, so ordinary drops, delays and duplicates are tolerated by the
``correct`` variant. The three buggy variants move one durability step out of order.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Literal, cast

from consumer_sink.model import (
    DEFAULT_BATCH_SIZE,
    DEFAULT_ROWS,
    PARTITIONS,
    SinkRow,
    SourceRow,
    decode_message,
    encode_message,
    make_source_rows,
    parse_sink_rows,
    parse_source_rows,
    transform_row,
)
from consumer_sink.store import BrokerStore, SinkStore
from simharness.incident import IncidentRow
from simharness.verify import (
    ChecksumMatchInvariant,
    Invariant,
    NoDuplicatesInvariant,
    NoLossInvariant,
    OffsetMonotonicInvariant,
    PerKeyOrderInvariant,
    SchemaRespectedInvariant,
)
from simharness.world import Node, World

Bug = Literal["correct", "commit_before_write", "non_idempotent_write", "no_fsync_sink"]
VARIANTS: tuple[str, ...] = (
    "correct",
    "commit_before_write",
    "non_idempotent_write",
    "no_fsync_sink",
)

PRODUCE_JITTER_NS = 1_000_000
PRODUCE_TIMEOUT_NS = 500_000_000
FETCH_TIMEOUT_NS = 500_000_000
FETCH_POLL_NS = 20_000_000
WRITE_TIMEOUT_NS = 500_000_000
POLL_NS = 10_000_000
TOKEN_GENERATION_STRIDE = 1_000_000


class ConsumerSinkScenario:
    """The reference pipeline, parameterised by a bug variant."""

    name = "consumer_sink"

    def __init__(
        self,
        bug: str = "correct",
        *,
        rows: int = DEFAULT_ROWS,
        batch_size: int = DEFAULT_BATCH_SIZE,
        incident: Sequence[IncidentRow] | None = None,
    ) -> None:
        if bug not in VARIANTS:
            raise ValueError(f"unknown bug variant: {bug!r}")
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0:
            raise ValueError("batch_size must be a positive int")
        if incident is not None:
            if not incident:
                raise ValueError("incident must not be empty")
            self._incident: tuple[IncidentRow, ...] | None = tuple(
                sorted(incident, key=lambda row: (row.partition, row.offset))
            )
            self.rows = len(self._incident)
        else:
            if isinstance(rows, bool) or not isinstance(rows, int) or rows <= 0:
                raise ValueError("rows must be a positive int")
            self._incident = None
            self.rows = rows
        self.bug = cast(Bug, bug)
        self.batch_size = batch_size
        self._source: list[SourceRow] = []
        self._timing: tuple[int, ...] | None = None

    @property
    def sink_mode(self) -> str:
        return "append" if self.bug == "non_idempotent_write" else "upsert"

    @property
    def fsync_sink(self) -> bool:
        return self.bug != "no_fsync_sink"

    @property
    def commit_before_write(self) -> bool:
        return self.bug == "commit_before_write"

    def source_rows(self) -> list[SourceRow]:
        """A copy of the deterministic input rows."""
        return [row.copy() for row in self._source]

    def setup(self, world: World) -> None:
        if self._incident is None:
            self._source = make_source_rows(self.rows, PARTITIONS)
            self._timing = None
        else:
            self._source = [
                SourceRow(
                    key=row.key,
                    value=row.value,
                    partition=row.partition,
                    offset=row.offset,
                )
                for row in self._incident
            ]
            self._timing = tuple(row.ts_ns for row in self._incident)
        world.add_node("broker", self._broker_start, crash_policy="lose_all")
        world.add_node("sink", self._sink_start, crash_policy="lose_all")
        world.add_node("producer", self._producer_start)
        world.add_node("consumer", self._consumer_start)

    def invariants(self, world: World) -> list[Invariant]:
        del world
        return [
            NoLossInvariant(),
            NoDuplicatesInvariant(),
            PerKeyOrderInvariant(),
            ChecksumMatchInvariant(),
            OffsetMonotonicInvariant(),
            SchemaRespectedInvariant(),
        ]

    def final_state(self, world: World) -> dict[str, Any]:
        broker_store = self._broker_store(world)
        sink_store = self._sink_store(world)
        return {
            "source": [dict(row) for row in self._source],
            "sink": [dict(row) for row in sink_store.rows],
            "commits": [dict(entry) for entry in broker_store.history],
        }

    async def _producer_start(self, node: Node) -> None:
        world = node.world
        rng = world.rng("app")
        base = node.generation * TOKEN_GENERATION_STRIDE
        timing = self._timing
        for start in range(0, len(self._source), self.batch_size):
            batch = self._source[start : start + self.batch_size]
            if timing is None:
                await world.loop.sleep(rng.randrange(0, PRODUCE_JITTER_NS))
            else:
                delay = timing[start] - timing[0] - world.loop.now_ns
                if delay > 0:
                    await world.loop.sleep(delay)
            token = base + start // self.batch_size
            payload = encode_message(
                {"type": "produce", "token": token, "rows": batch, "total": len(self._source)}
            )
            while True:
                world.net.send("producer", "broker", payload)
                ack = await self._recv_matching(node, "produce_ack", token, PRODUCE_TIMEOUT_NS)
                if ack is not None:
                    break
            world.log(
                "produced_batch",
                rows=len(batch),
                generation=node.generation,
            )
        world.log("producer_done", generation=node.generation)

    async def _broker_start(self, node: Node) -> None:
        world = node.world
        store = BrokerStore()
        try:
            data = await node.disk.read("/broker/journal")
        except FileNotFoundError:
            data = b""
        store.load(data)
        node.volatile["store"] = store
        world.log(
            "broker_restore",
            generation=node.generation,
            rows=len(store.log),
            commits=len(store.history),
        )
        while True:
            message = await world.net.recv("broker")
            decoded = decode_message(message.payload)
            kind = decoded.get("type")
            if kind == "produce":
                await self._broker_produce(node, store, decoded)
            elif kind == "fetch":
                self._broker_fetch(node, store, decoded)
            elif kind == "commit":
                await self._broker_commit(node, store, decoded)
            else:
                raise ValueError(f"unknown broker message: {kind!r}")

    async def _broker_produce(
        self, node: Node, store: BrokerStore, decoded: dict[str, Any]
    ) -> None:
        world = node.world
        rows = parse_source_rows(decoded.get("rows"))
        token = decoded.get("token")
        ack = encode_message({"type": "produce_ack", "token": token})
        fresh = [
            row for row in rows if (row["partition"], row["offset"]) not in store.log
        ]
        if not fresh:
            world.net.send("broker", "producer", ack)
            return
        data = b"".join(store.produce_entry(row) for row in fresh)
        try:
            await node.disk.append("/broker/journal", data)
            await node.disk.fsync("/broker/journal")
        except OSError as exc:
            world.log("broker_write_failed", rows=len(fresh), error=str(exc))
            return
        for row in fresh:
            store.produce(row)
        world.log("broker_produce", rows=len(fresh), total=len(store.log))
        world.net.send("broker", "producer", ack)

    def _broker_fetch(self, node: Node, store: BrokerStore, decoded: dict[str, Any]) -> None:
        rows = store.rows_after_committed(self.batch_size)
        done = store.complete(len(self._source)) and not rows
        payload = encode_message(
            {
                "type": "batch",
                "token": decoded.get("token"),
                "rows": rows,
                "done": done,
            }
        )
        node.world.net.send("broker", "consumer", payload)

    async def _broker_commit(
        self, node: Node, store: BrokerStore, decoded: dict[str, Any]
    ) -> None:
        world = node.world
        raw = decoded.get("offsets")
        if not isinstance(raw, list):
            raise ValueError("commit offsets must be a list")
        entries: list[tuple[int, int]] = []
        for item in raw:
            if not isinstance(item, dict):
                raise ValueError("commit entry must be a JSON object")
            partition = item.get("partition")
            offset = item.get("offset")
            if isinstance(partition, bool) or not isinstance(partition, int):
                raise ValueError("commit partition must be an int")
            if isinstance(offset, bool) or not isinstance(offset, int):
                raise ValueError("commit offset must be an int")
            if offset > store.committed.get(partition, -1):
                entries.append((partition, offset))
        if not entries:
            return
        try:
            await node.disk.append("/broker/journal", store.commit_entries(entries))
            await node.disk.fsync("/broker/journal")
        except OSError as exc:
            world.log("broker_commit_failed", error=str(exc))
            return
        for partition, offset in entries:
            store.commit(partition, offset)
        world.log("broker_commit", offsets=entries)

    async def _sink_start(self, node: Node) -> None:
        world = node.world
        store = SinkStore(self.sink_mode)
        try:
            data = await node.disk.read("/sink/journal")
        except FileNotFoundError:
            data = b""
        store.load(data)
        node.volatile["store"] = store
        world.log("sink_restore", generation=node.generation, rows=len(store.rows))
        while True:
            message = await world.net.recv("sink")
            decoded = decode_message(message.payload)
            if decoded.get("type") != "write":
                raise ValueError(f"unknown sink message: {decoded.get('type')!r}")
            await self._sink_write(node, store, decoded)

    async def _sink_write(
        self, node: Node, store: SinkStore, decoded: dict[str, Any]
    ) -> None:
        world = node.world
        rows = parse_sink_rows(decoded.get("rows"))
        token = decoded.get("token")
        try:
            await node.disk.append("/sink/journal", store.batch_entry(rows))
            store.apply(rows)
            if self.fsync_sink:
                await node.disk.fsync("/sink/journal")
        except OSError as exc:
            world.log("sink_write_failed", token=token, rows=len(rows), error=str(exc))
            return
        world.log("sink_write", token=token, rows=len(rows), durable=self.fsync_sink)
        world.net.send("sink", "consumer", encode_message({"type": "ack", "token": token}))

    async def _consumer_start(self, node: Node) -> None:
        world = node.world
        generation_base = node.generation * TOKEN_GENERATION_STRIDE
        fetch_seq = 0
        write_seq = 0
        while True:
            fetch_token = generation_base + fetch_seq
            fetch_seq += 1
            payload = encode_message({"type": "fetch", "token": fetch_token})
            world.net.send("consumer", "broker", payload)
            reply = await self._recv_matching(node, "batch", fetch_token, FETCH_TIMEOUT_NS)
            if reply is None:
                continue
            rows = parse_source_rows(reply.get("rows"))
            done = bool(reply.get("done"))
            if rows:
                batch = [transform_row(row) for row in rows]
                write_token = generation_base + write_seq
                write_seq += 1
                if self.commit_before_write:
                    self._send_commit(node, rows)
                    await self._write_batch(node, batch, write_token)
                else:
                    await self._write_batch(node, batch, write_token)
                    self._send_commit(node, rows)
            elif done:
                world.log("consumer_done", generation=node.generation)
                return
            else:
                await world.loop.sleep(FETCH_POLL_NS)

    async def _write_batch(self, node: Node, batch: list[SinkRow], token: int) -> None:
        world = node.world
        payload = encode_message({"type": "write", "token": token, "rows": batch})
        while True:
            world.net.send("consumer", "sink", payload)
            ack = await self._recv_matching(node, "ack", token, WRITE_TIMEOUT_NS)
            if ack is not None:
                return

    def _send_commit(self, node: Node, rows: list[SourceRow]) -> None:
        offsets: dict[int, int] = {}
        for row in rows:
            partition = row["partition"]
            offsets[partition] = max(offsets.get(partition, -1), row["offset"])
        entries = [
            {"partition": partition, "offset": offset}
            for partition, offset in sorted(offsets.items())
        ]
        node.world.net.send(
            "consumer",
            "broker",
            encode_message({"type": "commit", "offsets": entries}),
        )
        node.world.log("commit_sent", offsets=entries)

    async def _recv_matching(
        self, node: Node, kind: str, token: int, timeout_ns: int
    ) -> dict[str, Any] | None:
        loop = node.world.loop
        net = node.world.net
        deadline = loop.now_ns + timeout_ns
        while True:
            message = net.try_recv(node.name)
            if message is not None:
                decoded = decode_message(message.payload)
                if decoded.get("type") == kind and decoded.get("token") == token:
                    return decoded
                continue
            remaining = deadline - loop.now_ns
            if remaining <= 0:
                return None
            await loop.sleep(min(POLL_NS, remaining))

    def _broker_store(self, world: World) -> BrokerStore:
        node = world.nodes.get("broker")
        store = None if node is None else node.volatile.get("store")
        return store if isinstance(store, BrokerStore) else BrokerStore()

    def _sink_store(self, world: World) -> SinkStore:
        node = world.nodes.get("sink")
        store = None if node is None else node.volatile.get("store")
        return store if isinstance(store, SinkStore) else SinkStore(self.sink_mode)
