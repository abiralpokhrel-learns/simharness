"""Fault plans, the ten-fault catalog, generation and the virtual-time injector.

A ``Fault`` is ``{"at_ns": int, "kind": str, "args": dict}``. A plan is a list of faults
sorted by ``at_ns``; equal timestamps keep insertion order. Generation uses
``random.Random(f"{seed}:faults")`` so a seed alone always produces the same plan.
"""

from __future__ import annotations

import json
import random
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path
from typing import Any

from simharness.trace import canonical_json
from simharness.world import World

FAULT_KINDS = frozenset(
    {
        "kill_node",
        "restart_node",
        "partition",
        "drop_messages",
        "delay_messages",
        "duplicate_messages",
        "stall_disk",
        "fail_write",
        "corrupt_byte",
        "clock_skew",
    }
)

GENERATE_WINDOW_NS = 5_000_000_000
RESTART_MIN_NS = 1_000_000
RESTART_MAX_NS = 50_000_000


def _int_value(value: object, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field_name} must be an int")
    return value


@dataclass(frozen=True)
class Fault:
    """One scheduled fault."""

    at_ns: int
    kind: str
    args: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if isinstance(self.at_ns, bool) or not isinstance(self.at_ns, int):
            raise TypeError("at_ns must be an int")
        if self.at_ns < 0:
            raise ValueError("at_ns must be non-negative")
        if not isinstance(self.kind, str):
            raise TypeError("kind must be a str")
        if self.kind not in FAULT_KINDS:
            raise ValueError(f"unknown fault kind: {self.kind!r}")
        if not isinstance(self.args, dict):
            raise TypeError("args must be a dict")

    def to_json(self) -> dict[str, Any]:
        return {"at_ns": self.at_ns, "kind": self.kind, "args": dict(self.args)}

    @classmethod
    def from_json(cls, value: object) -> Fault:
        if not isinstance(value, Mapping):
            raise ValueError("fault must be a JSON object")
        at_ns = value.get("at_ns")
        kind = value.get("kind")
        args = value.get("args", {})
        if isinstance(at_ns, bool) or not isinstance(at_ns, int):
            raise ValueError("fault at_ns must be an int")
        if not isinstance(kind, str):
            raise ValueError("fault kind must be a str")
        if not isinstance(args, dict) or not all(isinstance(key, str) for key in args):
            raise ValueError("fault args must be an object with string keys")
        return cls(at_ns=at_ns, kind=kind, args={key: item for key, item in args.items()})


def normalize_plan(plan: Iterable[Fault | Mapping[str, Any]]) -> list[Fault]:
    """Validate faults and sort them stably by ``at_ns``."""
    faults: list[Fault] = []
    for item in plan:
        faults.append(item if isinstance(item, Fault) else Fault.from_json(item))
    return sorted(faults, key=lambda fault: fault.at_ns)


def plan_to_json(plan: Sequence[Fault]) -> str:
    """Serialise a plan canonically."""
    return canonical_json([fault.to_json() for fault in plan])


def plan_hash(plan: Sequence[Fault]) -> str:
    """Stable digest used by caches and failure reports."""
    return sha256(plan_to_json(plan).encode("ascii")).hexdigest()


def load_plan(path: str | Path) -> list[Fault]:
    """Read and validate a saved ``plan.json``."""
    text = Path(path).read_text(encoding="utf-8")
    try:
        decoded: object = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"invalid plan JSON: {exc.msg}") from exc
    if not isinstance(decoded, list):
        raise ValueError("plan must be a JSON list")
    try:
        return normalize_plan([Fault.from_json(item) for item in decoded])
    except (TypeError, ValueError) as exc:
        raise ValueError(f"invalid plan: {exc}") from exc


def save_plan(path: str | Path, plan: Sequence[Fault]) -> None:
    """Write a canonical plan, sorted by time."""
    ordered = normalize_plan(plan)
    Path(path).write_text(plan_to_json(ordered) + "\n", encoding="utf-8")


def _str_arg(args: Mapping[str, Any], name: str) -> str:
    value = args.get(name)
    if not isinstance(value, str) or not value:
        raise ValueError(f"fault arg {name!r} must be a non-empty str")
    return value


def _int_arg(args: Mapping[str, Any], name: str) -> int:
    value = args.get(name)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"fault arg {name!r} must be an int")
    return value


def _str_list_arg(args: Mapping[str, Any], name: str) -> list[str]:
    value = args.get(name)
    if not isinstance(value, list) or not value or not all(
        isinstance(item, str) and item for item in value
    ):
        raise ValueError(f"fault arg {name!r} must be a non-empty list of strings")
    return list(value)


def _spawn_heal(world: World, duration_ns: int, action: str, restore: Callable[[], None]) -> None:
    async def heal() -> None:
        await world.loop.sleep(duration_ns)
        restore()
        world.log(action, duration_ns=duration_ns)

    world.loop.spawn(heal(), name=f"fault:{action}", node="")


def apply_fault(world: World, fault: Fault) -> None:
    """Apply one fault immediately at the current virtual time."""
    kind = fault.kind
    args = fault.args
    if kind == "kill_node":
        name = _str_arg(args, "node")
        if name in world.nodes:
            world.kill(name)
    elif kind == "restart_node":
        name = _str_arg(args, "node")
        node = world.nodes.get(name)
        if node is not None and not node.alive:
            world.restart(name)
    elif kind == "partition":
        group_a = _str_list_arg(args, "group_a")
        group_b = _str_list_arg(args, "group_b")
        duration_ns = _int_arg(args, "duration_ns")
        world.net.partition(group_a, group_b)
        if duration_ns > 0:
            _spawn_heal(world, duration_ns, "partition_healed", world.net.heal)
    elif kind == "drop_messages":
        world.net.drop_next(
            _str_arg(args, "src"), _str_arg(args, "dst"), _int_arg(args, "count")
        )
    elif kind == "delay_messages":
        world.net.delay_next(
            _str_arg(args, "src"),
            _str_arg(args, "dst"),
            _int_arg(args, "extra_ns"),
            _int_arg(args, "count"),
        )
    elif kind == "duplicate_messages":
        world.net.dup_next(
            _str_arg(args, "src"), _str_arg(args, "dst"), _int_arg(args, "count")
        )
    elif kind == "stall_disk":
        name = _str_arg(args, "node")
        duration_ns = _int_arg(args, "duration_ns")
        disk = world.disks.get(name)
        if disk is not None:
            active_disk = disk
            active_disk.stall(duration_ns)
            if duration_ns > 0:
                _spawn_heal(
                    world,
                    duration_ns,
                    "disk_stall_healed",
                    lambda: active_disk.stall(0),
                )
    elif kind == "fail_write":
        name = _str_arg(args, "node")
        disk = world.disks.get(name)
        if disk is not None:
            disk.fail_writes(_int_arg(args, "count"))
    elif kind == "corrupt_byte":
        disk = world.disks.get(_str_arg(args, "node"))
        path = _str_arg(args, "path")
        if disk is not None:
            try:
                disk.corrupt_byte(path)
            except (FileNotFoundError, ValueError):
                world.log("fault_skipped", action="corrupt_byte", node=disk.node, path=path)
    elif kind == "clock_skew":
        name = _str_arg(args, "node")
        if name in world.nodes:
            world.clock_skew(name, _int_arg(args, "offset_ns"))
    world.notify_fault(kind, dict(args))


def _log_fault(world: World, fault: Fault) -> None:
    node = fault.args.get("node")
    world.loop.log(
        "fault",
        node=node if isinstance(node, str) else "",
        fault_kind=fault.kind,
        args=fault.args,
        at_ns=fault.at_ns,
        applied_ns=world.loop.now_ns,
    )


async def inject_plan(world: World, plan: Sequence[Fault]) -> None:
    """Sleep to each fault's virtual time, apply it, and log a ``fault`` event."""
    for fault in normalize_plan(plan):
        delay = fault.at_ns - world.loop.now_ns
        if delay > 0:
            await world.loop.sleep(delay)
        _log_fault(world, fault)
        apply_fault(world, fault)


@dataclass(frozen=True)
class CatalogEntry:
    """One weighted fault kind plus its deterministic argument sampler."""

    kind: str
    weight: int
    sampler: Callable[[random.Random], dict[str, Any]]

    def __post_init__(self) -> None:
        if self.kind not in FAULT_KINDS:
            raise ValueError(f"unknown fault kind: {self.kind!r}")
        if isinstance(self.weight, bool) or not isinstance(self.weight, int):
            raise TypeError("weight must be an int")
        if self.weight < 0:
            raise ValueError("weight must be non-negative")


def _pick_edge(rng: random.Random, nodes: Sequence[str]) -> tuple[str, str]:
    src, dst = rng.sample(list(nodes), 2)
    return src, dst


def default_catalog(nodes: Sequence[str]) -> list[CatalogEntry]:
    """The ten-fault catalogue with conservative default weights.

    ``corrupt_byte`` and standalone ``restart_node`` are present but weighted zero by
    default. Corruption is still applied exactly when a saved plan asks for it; the
    reference pipeline recovers journal damage only through its normal replay path.
    """
    ordered = sorted(set(nodes))
    if not ordered:
        raise ValueError("catalog needs at least one node")
    disk_nodes = ordered
    network_ready = len(ordered) >= 2

    def sample_node(rng: random.Random) -> dict[str, Any]:
        return {"node": rng.choice(ordered)}

    def sample_network(rng: random.Random) -> dict[str, Any]:
        src, dst = _pick_edge(rng, ordered)
        return {"src": src, "dst": dst, "count": rng.randint(1, 3)}

    def sample_partition(rng: random.Random) -> dict[str, Any]:
        shuffled = list(ordered)
        rng.shuffle(shuffled)
        cut = rng.randint(1, len(shuffled) - 1)
        return {
            "group_a": sorted(shuffled[:cut]),
            "group_b": sorted(shuffled[cut:]),
            "duration_ns": rng.randint(20_000_000, 300_000_000),
        }

    def sample_delay(rng: random.Random) -> dict[str, Any]:
        src, dst = _pick_edge(rng, ordered)
        return {
            "src": src,
            "dst": dst,
            "extra_ns": rng.randint(20_000_000, 500_000_000),
            "count": rng.randint(1, 3),
        }

    def sample_stall(rng: random.Random) -> dict[str, Any]:
        return {
            "node": rng.choice(disk_nodes),
            "duration_ns": rng.randint(1_000_000, 20_000_000),
        }

    def sample_fail_write(rng: random.Random) -> dict[str, Any]:
        return {"node": rng.choice(disk_nodes), "count": rng.randint(1, 2)}

    def sample_corrupt(rng: random.Random) -> dict[str, Any]:
        node = rng.choice(disk_nodes)
        path = "/sink/journal" if node == "sink" else "data"
        return {"node": node, "path": path}

    def sample_skew(rng: random.Random) -> dict[str, Any]:
        return {
            "node": rng.choice(ordered),
            "offset_ns": rng.randint(-100_000_000, 100_000_000),
        }

    entries = [
        CatalogEntry("kill_node", 2, sample_node),
        CatalogEntry("restart_node", 0, sample_node),
        CatalogEntry("partition", 2, sample_partition),
        CatalogEntry("drop_messages", 3, sample_network),
        CatalogEntry("delay_messages", 2, sample_delay),
        CatalogEntry("duplicate_messages", 3, sample_network),
        CatalogEntry("stall_disk", 1, sample_stall),
        CatalogEntry("fail_write", 2, sample_fail_write),
        CatalogEntry("corrupt_byte", 0, sample_corrupt),
        CatalogEntry("clock_skew", 1, sample_skew),
    ]
    if not network_ready:
        offline = {"partition", "drop_messages", "delay_messages", "duplicate_messages"}
        entries = [entry for entry in entries if entry.kind not in offline]
    return entries


def generate_plan(
    seed: int,
    catalog: Sequence[CatalogEntry],
    duration_ns: int,
    max_events: int = 12,
) -> list[Fault]:
    """Generate a deterministic fault plan for one seed."""
    if isinstance(seed, bool) or not isinstance(seed, int):
        raise TypeError("seed must be an int")
    if isinstance(duration_ns, bool) or not isinstance(duration_ns, int):
        raise TypeError("duration_ns must be an int")
    if duration_ns < 0:
        raise ValueError("duration_ns must be non-negative")
    if isinstance(max_events, bool) or not isinstance(max_events, int):
        raise TypeError("max_events must be an int")
    if max_events <= 0:
        raise ValueError("max_events must be positive")
    if not catalog:
        raise ValueError("catalog must be non-empty")

    rng = random.Random(f"{seed}:faults")
    weighted = [entry for entry in catalog if entry.weight > 0]
    if not weighted:
        raise ValueError("catalog has no positive-weight entries")
    nonkill = [entry for entry in weighted if entry.kind != "kill_node"]
    weights = [entry.weight for entry in weighted]
    window_ns = min(duration_ns, GENERATE_WINDOW_NS)
    target = rng.randint(1, max_events)
    faults: list[Fault] = []

    while len(faults) < target:
        entry = rng.choices(weighted, weights=weights, k=1)[0]
        at_ns = rng.randrange(window_ns + 1) if window_ns > 0 else 0
        args = entry.sampler(rng)
        if entry.kind != "kill_node":
            faults.append(Fault(at_ns, entry.kind, args))
            continue
        if len(faults) + 2 > target and nonkill:
            replacement = rng.choice(nonkill)
            replacement_args = replacement.sampler(rng)
            faults.append(Fault(at_ns, replacement.kind, replacement_args))
            continue
        delay_ns = rng.randint(RESTART_MIN_NS, RESTART_MAX_NS)
        if window_ns > delay_ns:
            at_ns = min(at_ns, window_ns - delay_ns)
        faults.append(Fault(at_ns, "kill_node", args))
        restart_args = {"node": args["node"]}
        faults.append(Fault(at_ns + delay_ns, "restart_node", restart_args))
    return normalize_plan(faults)
