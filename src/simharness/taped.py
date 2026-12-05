"""Tape-backed replay: run a recorded pipeline program inside the simulator.

``TapeIO`` implements :class:`~simharness.ports.ConsumerIO` on top of a
:class:`~simharness.tape.Tape` and a simulated node. ``TapeScenario`` plugs that
IO into the existing runner: the program is the real (ported) pipeline code,
faults come from normal fault plans, invariants run over the projected final
state, and the trace is hashed like any other run.

Faults are applied at the port boundary: drops and partitions delay or retry
deliveries (at-least-once broker semantics), duplicates deliver a batch twice,
and kills restart the program while the tape resumes from the last committed
cursor.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from typing import Any, Protocol

from simharness.checkpoints import checkpoint_filename
from simharness.kafka_broker import BrokerRecord, KafkaBrokerModel, tape_has_broker_events
from simharness.loop import Future
from simharness.ports import Delivery, EndOfStream, PipelineProgram
from simharness.tape import Tape, TapeDelivery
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

RETRY_NS = 2_000_000
DUPLICATE_DELAY_NS = 1_000_000
BROKER_POLL_NS = 1_000_000
FAULT_WINDOW_MARGIN_NS = 5_000_000
BROKER_STREAM = "kafka"
CHECKPOINT_PREFIX = "/checkpoints/"

Record = TapeDelivery | BrokerRecord


def _int_arg(args: Mapping[str, Any], name: str) -> int:
    value = args.get(name)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"fault arg {name!r} must be an int")
    return value


class TapeIO:
    """An IO port that serves recorded deliveries and a simulated disk."""

    def __init__(
        self,
        node: Node,
        tape: Tape,
        *,
        stream: str,
        broker: str,
        broker_model: KafkaBrokerModel | None = None,
    ) -> None:
        self.node = node
        self.tape = tape
        self.stream = stream
        self.broker = broker
        self._loop = node.world.loop
        self._deliveries: tuple[TapeDelivery, ...] = tape.deliveries
        self._broker_model = broker_model
        self._position = 0
        self._delivery_counter = 0
        self._committed_cursor = -1
        self._commit_log: list[dict[str, int]] = []
        self._broker_alive: bool = True
        self._drop_next = 0
        self._delay_next = 0
        self._delay_ns = 0
        self._duplicate_next = 0
        self._pending_duplicate: Record | None = None
        self._partition_until_ns = 0

    def _broker_is_alive(self) -> bool:
        return self._broker_alive

    def now_ns(self) -> int:
        return self._loop.now_ns

    async def sleep(self, ns: int) -> None:
        if isinstance(ns, bool) or not isinstance(ns, int):
            raise TypeError("ns must be an int")
        if ns < 0:
            raise ValueError("ns must be non-negative")
        await self._loop.sleep(ns)

    async def receive(self) -> Delivery:
        if self._broker_model is None:
            return await self._receive_flat()
        return await self._receive_brokered()

    async def _receive_flat(self) -> Delivery:
        while True:
            if not self._broker_is_alive():
                await self._loop.sleep(BROKER_POLL_NS)
                continue
            now = self._loop.now_ns
            if self._partition_until_ns > now:
                await self._loop.sleep(self._partition_until_ns - now)
                continue
            if isinstance(self._pending_duplicate, TapeDelivery):
                delivery = self._pending_duplicate
                self._pending_duplicate = None
                await self._loop.sleep(DUPLICATE_DELAY_NS)
                self._log("dup", delivery)
                return self._delivery(delivery)
            if self._position >= len(self._deliveries):
                raise EndOfStream
            record = self._deliveries[self._position]
            extra = self._delay_ns if self._delay_next > 0 else 0
            due = record.t_ns + extra
            if due > self._loop.now_ns:
                await self._loop.sleep(due - self._loop.now_ns)
            if self._drop_next > 0:
                self._drop_next -= 1
                self._log("drop", record)
                await self._loop.sleep(RETRY_NS)
                continue
            self._position += 1
            if self._delay_next > 0:
                self._delay_next -= 1
            if self._duplicate_next > 0:
                self._duplicate_next -= 1
                self._pending_duplicate = record
            self._log("deliver", record)
            return self._delivery(record)

    async def _receive_brokered(self) -> Delivery:
        model = self._broker_model
        if model is None:  # pragma: no cover - receive() dispatches on this
            raise RuntimeError("brokered receive requires a broker model")
        while True:
            if not self._broker_is_alive():
                await self._loop.sleep(BROKER_POLL_NS)
                continue
            now = self._loop.now_ns
            if self._partition_until_ns > now:
                await self._loop.sleep(self._partition_until_ns - now)
                continue
            if isinstance(self._pending_duplicate, BrokerRecord):
                duplicate = self._pending_duplicate
                self._pending_duplicate = None
                await self._loop.sleep(DUPLICATE_DELAY_NS)
                self._log("dup", duplicate)
                return self._broker_delivery(duplicate)
            model.advance(now)
            record = model.next_record(self.node.name)
            if record is None:
                wake_ns = model.next_wake_ns(self.node.name)
                if wake_ns is None:
                    raise EndOfStream
                delay = wake_ns - now
                await self._loop.sleep(delay if delay > 0 else BROKER_POLL_NS)
                continue
            extra = self._delay_ns if self._delay_next > 0 else 0
            due = record.t_ns + extra
            if due > self._loop.now_ns:
                await self._loop.sleep(due - self._loop.now_ns)
            # A kill or partition fault may have arrived while the delivery slept.
            if not self._broker_is_alive():
                continue
            if self._partition_until_ns > self._loop.now_ns:
                continue
            if self._drop_next > 0:
                self._drop_next -= 1
                self._log("drop", record)
                await self._loop.sleep(RETRY_NS)
                continue
            model.mark_delivered(record)
            if self._delay_next > 0:
                self._delay_next -= 1
            if self._duplicate_next > 0:
                self._duplicate_next -= 1
                self._pending_duplicate = record
            self._log("deliver", record)
            return self._broker_delivery(record)

    async def commit(self, cursor: int, offsets: Mapping[int, int]) -> None:
        if isinstance(cursor, bool) or not isinstance(cursor, int):
            raise TypeError("cursor must be an int")
        if cursor < self._committed_cursor:
            raise ValueError("commit cursor must not go backwards")
        self._committed_cursor = cursor
        entries = sorted(offsets.items())
        for partition, offset in entries:
            if isinstance(partition, bool) or not isinstance(partition, int):
                raise TypeError("commit partition must be an int")
            if isinstance(offset, bool) or not isinstance(offset, int):
                raise TypeError("commit offset must be an int")
        if self._broker_model is not None:
            self._broker_model.advance(self._loop.now_ns)
            self._broker_model.commit_partition_numbers(dict(entries))
        for partition, offset in entries:
            self._commit_log.append({"partition": partition, "offset": offset})
        self._loop.log(
            "app",
            node=self.node.name,
            action="commit",
            cursor=cursor,
            offsets=[[partition, offset] for partition, offset in entries],
        )

    def commits(self) -> list[dict[str, int]]:
        """Committed offsets in commit order."""
        return [dict(entry) for entry in self._commit_log]

    def restart(self) -> None:
        """Resume after a node restart: redeliver everything uncommitted."""
        if self._broker_model is not None:
            self._broker_model.advance(self._loop.now_ns)
            self._broker_model.restart_consumer(self.node.name)
            self._pending_duplicate = None
            self._loop.log(
                "app",
                node=self.node.name,
                action="tape_restart",
                cursor=self._committed_cursor,
                committed=[
                    [topic, partition, self._broker_model.committed_offset(topic, partition)]
                    for topic, partition in self._broker_model.partitions
                ],
            )
            return
        self._position = self._committed_cursor + 1
        self._pending_duplicate = None
        self._loop.log(
            "app",
            node=self.node.name,
            action="tape_restart",
            cursor=self._committed_cursor,
            position=self._position,
        )

    def on_fault(self, kind: str, args: dict[str, Any]) -> None:
        """Adapt simulator faults to the recorded delivery stream."""
        if kind == "partition":
            groups = args.get("group_a", []), args.get("group_b", [])
            if self._separates(groups[0], groups[1]):
                duration = _int_arg(args, "duration_ns")
                self._partition_until_ns = max(
                    self._partition_until_ns, self._loop.now_ns + duration
                )
        elif kind == "drop_messages":
            if args.get("dst") == self.node.name:
                self._drop_next += _int_arg(args, "count")
        elif kind == "delay_messages":
            if args.get("dst") == self.node.name:
                self._delay_ns = max(self._delay_ns, _int_arg(args, "extra_ns"))
                self._delay_next += _int_arg(args, "count")
        elif kind == "duplicate_messages":
            if args.get("dst") == self.node.name:
                self._duplicate_next += _int_arg(args, "count")
        elif kind == "kill_node" and args.get("node") == self.broker:
            self._broker_alive = False
            if self._broker_model is not None:
                self._broker_model.set_broker_alive(False)
        elif kind == "restart_node" and args.get("node") == self.broker:
            self._broker_alive = True
            if self._broker_model is not None:
                self._broker_model.set_broker_alive(True)

    async def read(self, path: str) -> bytes:
        return await self.node.disk.read(path)

    async def write(self, path: str, data: bytes) -> None:
        await self.node.disk.write(path, data)

    async def append(self, path: str, data: bytes) -> None:
        await self.node.disk.append(path, data)

    async def fsync(self, path: str) -> None:
        await self.node.disk.fsync(path)

    def checkpoint_path(self, key: str) -> str:
        """Return the simulated-disk path that stores one checkpoint key."""
        return CHECKPOINT_PREFIX + checkpoint_filename(key)

    async def checkpoint(self, key: str, value: bytes) -> None:
        if not isinstance(value, bytes):
            raise TypeError("checkpoint value must be bytes")
        path = self.checkpoint_path(key)
        await self.node.disk.write(path, value)
        await self.node.disk.fsync(path)
        self._loop.log(
            "app",
            node=self.node.name,
            action="checkpoint",
            key=key,
            path=path,
            bytes=len(value),
        )

    async def restore(self, key: str) -> bytes | None:
        try:
            return await self.node.disk.read(self.checkpoint_path(key))
        except FileNotFoundError:
            return None

    def _delivery(self, record: TapeDelivery) -> Delivery:
        return Delivery(
            cursor=record.seq,
            stream=self.stream,
            payload=record.payload,
            received_ns=self._loop.now_ns,
        )

    def _broker_delivery(self, record: BrokerRecord) -> Delivery:
        self._delivery_counter += 1
        return Delivery(
            cursor=self._delivery_counter,
            stream=self.stream,
            payload=record.payload,
            received_ns=self._loop.now_ns,
        )

    def _separates(self, group_a: object, group_b: object) -> bool:
        if not isinstance(group_a, list) or not isinstance(group_b, list):
            return False
        return (self.node.name in group_a and self.broker in group_b) or (
            self.node.name in group_b and self.broker in group_a
        )

    def _log(self, kind: str, record: Record) -> None:
        self._loop.log(
            kind,
            node=self.node.name,
            seq=record.seq,
            at_ns=record.t_ns,
            stream=self.stream,
            bytes=len(record.payload),
        )


class TapeProjector(Protocol):
    """Build invariant state from a tape, its replay IO and the world."""

    def __call__(self, tape: Tape, io: TapeIO, world: World) -> dict[str, Any]: ...


class TapeScenario:
    """Run a ported pipeline program against a recorded tape."""

    name = "taped_consumer"

    def __init__(
        self,
        tape: Tape,
        program: PipelineProgram,
        projector: TapeProjector,
        *,
        crash_policy: str = "lose_all",
        stream: str | None = None,
        consumer: str = "consumer",
        broker: str = "broker",
    ) -> None:
        self._tape = tape
        self._program = program
        self._projector = projector
        self._crash_policy = crash_policy
        self._broker_model: KafkaBrokerModel | None = None
        if tape_has_broker_events(tape):
            selected_stream = BROKER_STREAM if stream is None else stream
            model = KafkaBrokerModel.from_tape(tape, consumer=consumer)
            deliveries = model.deliveries(stream=selected_stream)
            if not deliveries:
                raise ValueError("taped replay requires at least one recorded delivery")
            self._broker_model = model
            self._replay_tape = replace(
                tape, stream=selected_stream, deliveries=deliveries
            )
        else:
            fallback_stream = tape.stream if stream is None else stream
            if fallback_stream is None:
                raise ValueError("taped replay requires a delivery tape with a stream")
            selected_stream = fallback_stream
            if not tape.deliveries:
                raise ValueError("taped replay requires at least one recorded delivery")
            self._replay_tape = tape
        self._stream: str = selected_stream
        self._consumer = consumer
        self._broker = broker
        self._io: TapeIO | None = None

    def setup(self, world: World) -> None:
        world.add_node(self._broker, self._broker_start)
        node = world.add_node(self._consumer, self._start, crash_policy=self._crash_policy)
        self._io = TapeIO(
            node,
            self._replay_tape,
            stream=self._stream,
            broker=self._broker,
            broker_model=self._broker_model,
        )
        world.on_fault(self._io.on_fault)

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

    def fault_window_ns(self) -> int:
        """Generated plans target the recorded run, not the 60 s default."""
        return self._tape.duration_ns + FAULT_WINDOW_MARGIN_NS

    def final_state(self, world: World) -> dict[str, Any]:
        if self._io is None:
            raise RuntimeError("setup() has not run")
        return self._projector(self._replay_tape, self._io, world)

    async def _start(self, node: Node) -> None:
        if self._io is None:
            raise RuntimeError("setup() has not run")
        if node.generation > 0:
            self._io.restart()
        await self._program.run(self._io)

    async def _broker_start(self, node: Node) -> None:
        await Future(node.world.loop)
