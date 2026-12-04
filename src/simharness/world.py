"""World and Node: ownership of loop, network, disks, nodes and trace.

A World is the root of one simulated run. Node tasks can crash, be killed and be
restarted. Only ``node.disk`` survives a restart; everything else is volatile.
"""

from __future__ import annotations

import random
from collections.abc import Callable, Coroutine
from typing import Any

from simharness.disk import SimDisk
from simharness.loop import SimLoop
from simharness.net import SimNet
from simharness.trace import Event, Trace

StartFunc = Callable[["Node"], Coroutine[Any, Any, None]]
FaultListener = Callable[[str, dict[str, Any]], None]


class Node:
    """One simulated node: an identity, a disk, and volatile state."""

    __slots__ = (
        "_world",
        "alive",
        "clock_skew_ns",
        "disk",
        "generation",
        "name",
        "start",
        "volatile",
    )

    def __init__(
        self,
        world: World,
        name: str,
        start: StartFunc,
        disk: SimDisk,
        generation: int,
    ) -> None:
        self._world = world
        self.name = name
        self.start = start
        self.disk = disk
        self.generation = generation
        self.alive = True
        self.clock_skew_ns = 0
        self.volatile: dict[str, Any] = {}

    @property
    def world(self) -> World:
        """The world that owns this node."""
        return self._world

    def now(self) -> int:
        """The node's view of virtual time, including any clock skew."""
        return self._world.loop.now_ns + self.clock_skew_ns


class World:
    """Owns the loop, network, disks and nodes for a single run."""

    def __init__(self, seed: int) -> None:
        self.loop = SimLoop(seed)
        self.net = SimNet(self.loop)
        self.nodes: dict[str, Node] = {}
        self.disks: dict[str, SimDisk] = {}
        self._fault_listeners: list[FaultListener] = []

    def on_fault(self, listener: FaultListener) -> None:
        """Register a callback invoked whenever a fault is applied to this world."""
        self._fault_listeners.append(listener)

    def notify_fault(self, kind: str, args: dict[str, Any]) -> None:
        """Tell every registered listener about a fault that was just applied."""
        for listener in self._fault_listeners:
            listener(kind, dict(args))

    @property
    def trace(self) -> Trace:
        return self.loop.trace

    @property
    def now_ns(self) -> int:
        return self.loop.now_ns

    def rng(self, stream: str) -> random.Random:
        """Return the seeded RNG for one stream."""
        return self.loop.rng(stream)

    def add_node(
        self,
        name: str,
        start: StartFunc,
        *,
        crash_policy: str = "random_each",
    ) -> Node:
        """Create a node and schedule its start coroutine."""
        if name in self.nodes:
            raise ValueError(f"node already exists: {name!r}")
        disk = SimDisk(self.loop, name, crash_policy=crash_policy)
        node = Node(self, name, start, disk, generation=0)
        self.nodes[name] = node
        self.disks[name] = disk
        self.net.restart(name)
        self._spawn_start(node)
        return node

    def kill(self, name: str) -> None:
        """Cancel a node's tasks, discard volatile state, and crash its disk."""
        node = self.nodes[name]
        if not node.alive:
            return
        self.loop.cancel_node(name)
        node.alive = False
        node.volatile.clear()
        self.net.kill(name)
        node.disk.apply_crash_policy()
        self.loop.log("node_kill", node=name, generation=node.generation)

    def restart(self, name: str) -> Node:
        """Create a fresh node with the same disk and run its start coroutine."""
        old = self.nodes[name]
        if old.alive:
            raise RuntimeError(f"node is still alive: {name!r}")
        node = Node(self, name, old.start, old.disk, generation=old.generation + 1)
        self.nodes[name] = node
        self.net.restart(name)
        self.loop.log("node_restart", node=name, generation=node.generation)
        self._spawn_start(node)
        return node

    def log(self, kind: str, **detail: Any) -> Event:
        """Write an application trace event."""
        payload: dict[str, Any] = {"action": kind, **detail}
        return self.loop.log("app", **payload)

    def clock_skew(self, name: str, offset_ns: int) -> None:
        """Adjust one node's view of virtual time."""
        if isinstance(offset_ns, bool) or not isinstance(offset_ns, int):
            raise TypeError("offset_ns must be an int")
        self.nodes[name].clock_skew_ns += offset_ns

    def _spawn_start(self, node: Node) -> None:
        self.loop.spawn(
            node.start(node),
            name=f"{node.name}:start",
            node=node.name,
        )
