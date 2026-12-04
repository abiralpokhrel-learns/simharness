"""SimNet delivery, controls, and determinism."""

from __future__ import annotations

import pytest

from simharness.loop import SimLoop
from simharness.net import Message, SimNet


def run_order(seed: int) -> tuple[list[int], str]:
    loop = SimLoop(seed)
    net = SimNet(loop)
    received: list[int] = []

    async def main() -> None:
        for index in range(10):
            net.send("a", "b", str(index).encode())
        for _ in range(10):
            received.append(int((await net.recv("b")).payload))

    loop.spawn(main(), name="main", node="a")
    assert loop.run(until_ns=1_000_000_000, max_events=10_000) == "idle"
    return received, loop.trace.hash


def test_same_seed_produces_identical_message_order() -> None:
    assert run_order(42) == run_order(42)


def test_jitter_reorders_messages() -> None:
    order, _ = run_order(0)
    assert sorted(order) == list(range(10))
    assert order != list(range(10))


def test_try_recv_returns_queued_messages_without_blocking() -> None:
    loop = SimLoop(1)
    net = SimNet(loop, lat_min_ns=1_000, lat_max_ns=1_000)
    seen: list[Message | None] = []

    async def main() -> None:
        net.send("a", "b", b"queued")
        await loop.sleep(10_000)
        seen.append(net.try_recv("b"))
        seen.append(net.try_recv("b"))

    loop.spawn(main(), name="main", node="a")
    assert loop.run(until_ns=100_000, max_events=1_000) == "idle"
    assert seen[0] is not None
    assert seen[0].payload == b"queued"
    assert seen[1] is None


def test_message_identity_and_payload() -> None:
    loop = SimLoop(1)
    net = SimNet(loop, lat_min_ns=1_000, lat_max_ns=2_000)
    messages: list[Message] = []

    async def main() -> None:
        sent = net.send("a", "b", b"hello")
        messages.append(sent)
        messages.append(await net.recv("b"))

    loop.spawn(main(), name="main", node="a")
    assert loop.run(until_ns=1_000_000, max_events=1_000) == "idle"

    sent, received = messages
    assert sent.id == "a>b#0"
    assert sent == received
    assert received.payload == b"hello"
    sends = [event for event in loop.trace.events if event.kind == "send"]
    delivers = [event for event in loop.trace.events if event.kind == "deliver"]
    assert sends[0].detail["id"] == "a>b#0"
    assert delivers[0].detail["id"] == "a>b#0"


def test_partition_blocks_and_heal_restores_delivery() -> None:
    loop = SimLoop(2)
    net = SimNet(loop, lat_min_ns=1_000, lat_max_ns=2_000)
    received: list[bytes] = []

    async def main() -> None:
        net.partition(["a"], ["b"])
        net.send("a", "b", b"blocked")
        await loop.sleep(10_000)
        net.heal()
        net.send("a", "b", b"allowed")
        received.append((await net.recv("b")).payload)

    loop.spawn(main(), name="main", node="a")
    assert loop.run(until_ns=1_000_000, max_events=1_000) == "idle"

    assert received == [b"allowed"]
    drops = [event for event in loop.trace.events if event.kind == "drop"]
    assert [event.detail["reason"] for event in drops] == ["partition"]


def test_partition_allows_messages_within_a_group() -> None:
    loop = SimLoop(3)
    net = SimNet(loop, lat_min_ns=1_000, lat_max_ns=2_000)
    received: list[bytes] = []

    async def main() -> None:
        net.partition(["a", "c"], ["b"])
        net.send("a", "a", b"self")
        received.append((await net.recv("a")).payload)

    loop.spawn(main(), name="main", node="a")
    assert loop.run(until_ns=100_000, max_events=1_000) == "idle"
    assert received == [b"self"]


def test_drop_next_discards_the_requested_prefix() -> None:
    loop = SimLoop(4)
    net = SimNet(loop, lat_min_ns=1_000, lat_max_ns=2_000)
    received: list[str] = []

    async def main() -> None:
        net.drop_next("a", "b", 2)
        for index in range(3):
            net.send("a", "b", str(index).encode())
        received.append((await net.recv("b")).id)

    loop.spawn(main(), name="main", node="a")
    assert loop.run(until_ns=1_000_000, max_events=1_000) == "idle"

    assert received == ["a>b#2"]
    drops = [event for event in loop.trace.events if event.kind == "drop"]
    assert [event.detail["id"] for event in drops] == ["a>b#0", "a>b#1"]
    assert {event.detail["reason"] for event in drops} == {"drop_next"}


def test_delay_next_can_reorder_messages() -> None:
    loop = SimLoop(5)
    net = SimNet(loop, lat_min_ns=1_000, lat_max_ns=1_000)
    received: list[int] = []

    async def main() -> None:
        net.delay_next("a", "b", 10_000, 1)
        net.send("a", "b", b"0")
        net.send("a", "b", b"1")
        received.append(int((await net.recv("b")).payload))
        received.append(int((await net.recv("b")).payload))

    loop.spawn(main(), name="main", node="a")
    assert loop.run(until_ns=1_000_000, max_events=1_000) == "idle"

    assert received == [1, 0]
    deliveries = [event for event in loop.trace.events if event.kind == "deliver"]
    assert deliveries[0].detail["id"] == "a>b#1"
    assert deliveries[1].detail["id"] == "a>b#0"


def test_dup_next_delivers_twice() -> None:
    loop = SimLoop(6)
    net = SimNet(loop, lat_min_ns=1_000, lat_max_ns=2_000)
    payloads: list[bytes] = []

    async def main() -> None:
        net.dup_next("a", "b", 1)
        net.send("a", "b", b"twice")
        payloads.append((await net.recv("b")).payload)
        payloads.append((await net.recv("b")).payload)

    loop.spawn(main(), name="main", node="a")
    assert loop.run(until_ns=1_000_000, max_events=1_000) == "idle"

    assert payloads == [b"twice", b"twice"]
    assert len([event for event in loop.trace.events if event.kind == "dup"]) == 1
    assert len([event for event in loop.trace.events if event.kind == "deliver"]) == 2


def test_dead_node_discards_messages_until_restarted() -> None:
    loop = SimLoop(7)
    net = SimNet(loop, lat_min_ns=1_000, lat_max_ns=2_000)
    received: list[bytes] = []

    async def main() -> None:
        net.kill("b")
        net.send("a", "b", b"lost")
        net.restart("b")
        net.send("a", "b", b"found")
        received.append((await net.recv("b")).payload)

    loop.spawn(main(), name="main", node="a")
    assert loop.run(until_ns=1_000_000, max_events=1_000) == "idle"

    assert received == [b"found"]
    drops = [event for event in loop.trace.events if event.kind == "drop"]
    assert [event.detail["reason"] for event in drops] == ["dead_node"]


def test_in_flight_message_to_killed_receiver_is_discarded() -> None:
    loop = SimLoop(9)
    net = SimNet(loop, lat_min_ns=5_000, lat_max_ns=5_000)

    async def main() -> None:
        net.send("a", "b", b"late")
        await loop.sleep(1)
        net.kill("b")
        await loop.sleep(10)

    loop.spawn(main(), name="main", node="a")
    assert loop.run(until_ns=100_000, max_events=1_000) == "idle"

    assert not [event for event in loop.trace.events if event.kind == "deliver"]
    drops = [event for event in loop.trace.events if event.kind == "drop"]
    assert [event.detail["reason"] for event in drops] == ["dead_node"]


def test_in_flight_message_from_killed_sender_still_delivers() -> None:
    loop = SimLoop(8)
    net = SimNet(loop, lat_min_ns=1_000, lat_max_ns=2_000)
    received: list[bytes] = []

    async def main() -> None:
        net.send("a", "b", b"in-flight")
        net.kill("a")
        received.append((await net.recv("b")).payload)

    loop.spawn(main(), name="main", node="a")
    assert loop.run(until_ns=1_000_000, max_events=1_000) == "idle"
    assert received == [b"in-flight"]


def test_net_rejects_invalid_configuration() -> None:
    loop = SimLoop(0)
    with pytest.raises(ValueError, match="at least"):
        SimNet(loop, lat_min_ns=10, lat_max_ns=5)

    net = SimNet(loop)
    with pytest.raises(ValueError, match="non-empty"):
        net.partition([], ["b"])
    with pytest.raises(ValueError, match="overlap"):
        net.partition(["a"], ["a"])
    with pytest.raises(ValueError, match="positive"):
        net.drop_next("a", "b", 0)
    with pytest.raises(ValueError, match="non-negative"):
        net.delay_next("a", "b", -1, 1)
    with pytest.raises(ValueError, match="positive"):
        net.dup_next("a", "b", 0)
    with pytest.raises(TypeError, match="payload must be bytes"):
        net.send("a", "b", "text")  # type: ignore[arg-type]
