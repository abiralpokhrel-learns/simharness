"""Stable end-to-end scenario used to pin committed golden trace hashes."""

from __future__ import annotations

from simharness.world import Node, World


def golden_run(seed: int) -> str:
    """Run the golden scenario and return its trace hash."""
    world = World(seed)

    async def producer(node: Node) -> None:
        for index in range(4):
            await world.loop.sleep(world.rng("app").randrange(0, 1_000_000))
            world.net.send("producer", "consumer", str(index).encode())

    async def consumer(node: Node) -> None:
        for _ in range(4):
            message = await world.net.recv("consumer")
            world.log("consume", offset=int(message.payload))
            await node.disk.append("/sink", message.payload)
            await node.disk.fsync("/sink")

    world.add_node("producer", producer)
    world.add_node("consumer", consumer)
    reason = world.loop.run(until_ns=1_000_000_000, max_events=10_000)
    if reason != "idle":
        raise RuntimeError(f"golden scenario stopped with {reason!r}")
    return world.trace.hash
