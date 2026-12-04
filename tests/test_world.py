"""World and Node lifecycle: start, kill, restart and clock skew."""

from __future__ import annotations

import pytest

from simharness.world import Node, World


def cancel_all(world: World) -> None:
    for task in world.loop.tasks:
        task.cancel()


def test_start_coroutine_runs_and_logs() -> None:
    world = World(0)
    observed: list[tuple[str, int]] = []

    async def worker(node: Node) -> None:
        observed.append((node.name, node.now()))
        world.log("started", value=1)

    world.add_node("n1", worker)
    assert world.loop.run(until_ns=1_000, max_events=100) == "idle"
    assert observed == [("n1", 0)]

    app = [event for event in world.trace.events if event.kind == "app"]
    assert app[0].detail == {"action": "started", "value": 1}


def test_kill_cancels_tasks_and_restart_keeps_only_durable_state() -> None:
    world = World(1)
    observed: list[tuple[object, ...]] = []

    async def worker(node: Node) -> None:
        observed.append(("start", node.generation))
        if node.generation == 0:
            node.volatile["secret"] = "volatile"
            await node.disk.write("/state", b"durable")
            await node.disk.fsync("/state")
            await world.loop.sleep(100)
            observed.append(("not-cancelled",))
        else:
            observed.append(("volatile", dict(node.volatile)))
            observed.append(("disk", await node.disk.read("/state")))

    first = world.add_node("n1", worker)

    async def control(node: Node) -> None:
        await world.loop.sleep(10)
        world.kill("n1")
        await world.loop.sleep(10)
        world.restart("n1")

    world.add_node("ctl", control)
    assert world.loop.run(until_ns=1_000, max_events=1_000) == "idle"

    assert all(entry[0] != "not-cancelled" for entry in observed)
    assert ("start", 0) in observed
    assert ("start", 1) in observed
    assert ("volatile", {}) in observed
    assert ("disk", b"durable") in observed

    restarted = world.nodes["n1"]
    assert restarted is not first
    assert restarted.disk is first.disk

    kinds = [event.kind for event in world.trace.events]
    for kind in ("node_kill", "node_restart", "disk_crash"):
        assert kind in kinds


def test_kill_is_idempotent() -> None:
    world = World(2)

    async def worker(node: Node) -> None:
        await world.loop.sleep(100)

    node = world.add_node("n", worker)
    world.kill("n")
    world.kill("n")

    assert not node.alive
    assert len([event for event in world.trace.events if event.kind == "node_kill"]) == 1
    assert len([event for event in world.trace.events if event.kind == "disk_crash"]) == 1


def test_lifecycle_errors_are_reported() -> None:
    world = World(3)

    async def worker(node: Node) -> None:
        await world.loop.sleep(100)

    node = world.add_node("n", worker)
    with pytest.raises(ValueError, match="already exists"):
        world.add_node("n", worker)
    with pytest.raises(RuntimeError, match="still alive"):
        world.restart("n")
    with pytest.raises(KeyError):
        world.kill("missing")
    with pytest.raises(KeyError):
        world.restart("missing")
    assert node.alive
    cancel_all(world)


def test_kill_and_restart_toggle_network_liveness() -> None:
    world = World(4)

    async def worker(node: Node) -> None:
        await world.loop.sleep(100)

    world.add_node("b", worker)
    world.kill("b")
    assert not world.net.is_alive("b")

    world.net.send("a", "b", b"lost")
    drops = [event for event in world.trace.events if event.kind == "drop"]
    assert [event.detail["reason"] for event in drops] == ["dead_node"]

    world.restart("b")
    assert world.net.is_alive("b")
    cancel_all(world)


def test_node_clock_skew_changes_now() -> None:
    world = World(5)
    observed: list[int] = []

    async def worker(node: Node) -> None:
        observed.append(node.now())

    world.add_node("n", worker)
    world.clock_skew("n", 5)
    assert world.loop.run(until_ns=1_000, max_events=100) == "idle"

    assert observed == [5]
    assert world.nodes["n"].now() == 5
    world.clock_skew("n", 2)
    assert world.nodes["n"].now() == 7
