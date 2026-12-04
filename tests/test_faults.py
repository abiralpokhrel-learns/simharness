"""Fault plans, catalog generation, and injection effects in virtual time."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from simharness.faults import (
    FAULT_KINDS,
    CatalogEntry,
    Fault,
    apply_fault,
    default_catalog,
    generate_plan,
    inject_plan,
    load_plan,
    normalize_plan,
    plan_hash,
    plan_to_json,
    save_plan,
)
from simharness.world import Node, World

NODES = ["producer", "broker", "consumer", "sink"]


def test_fault_validation_and_json_roundtrip() -> None:
    fault = Fault(10, "kill_node", {"node": "broker"})
    assert fault.to_json() == {"at_ns": 10, "kind": "kill_node", "args": {"node": "broker"}}
    assert Fault.from_json(fault.to_json()) == fault

    with pytest.raises(ValueError, match="unknown fault"):
        Fault(0, "meteor", {})
    with pytest.raises(ValueError, match="non-negative"):
        Fault(-1, "kill_node", {})
    with pytest.raises(TypeError, match="at_ns"):
        Fault(True, "kill_node", {})
    with pytest.raises(TypeError, match="args"):
        Fault(0, "kill_node", [])  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="JSON object"):
        Fault.from_json("not a fault")
    with pytest.raises(ValueError, match="at_ns"):
        Fault.from_json({"at_ns": "soon", "kind": "kill_node", "args": {}})


def test_plan_normalisation_is_stable_and_json_roundtrips(tmp_path: Path) -> None:
    first = Fault(10, "clock_skew", {"node": "a", "offset_ns": 1})
    second = Fault(5, "drop_messages", {"src": "a", "dst": "b", "count": 1})
    third = Fault(10, "duplicate_messages", {"src": "a", "dst": "b", "count": 2})

    ordered = normalize_plan([first, second, third])
    assert ordered == [second, first, third]
    assert plan_hash(ordered) == plan_hash([second, first, third])

    path = tmp_path / "plan.json"
    save_plan(path, [first, second, third])
    assert load_plan(path) == ordered
    assert json.loads(plan_to_json(ordered)) == [fault.to_json() for fault in ordered]


def test_bad_plan_files_are_rejected(tmp_path: Path) -> None:
    path = tmp_path / "plan.json"
    path.write_text("{", encoding="utf-8")
    with pytest.raises(ValueError, match="invalid plan JSON"):
        load_plan(path)

    path.write_text('{"not": "a list"}', encoding="utf-8")
    with pytest.raises(ValueError, match="JSON list"):
        load_plan(path)

    path.write_text('[{"at_ns": 0, "kind": "nope", "args": {}}]', encoding="utf-8")
    with pytest.raises(ValueError, match="invalid plan"):
        load_plan(path)


def test_default_catalog_contains_exactly_the_ten_fault_kinds() -> None:
    catalog = default_catalog(NODES)
    assert {entry.kind for entry in catalog} == FAULT_KINDS
    assert len(catalog) == 10
    weights = {entry.kind: entry.weight for entry in catalog}
    assert weights["corrupt_byte"] == 0
    assert weights["restart_node"] == 0
    assert all(weight >= 0 for weight in weights.values())


def test_default_catalog_for_one_node_omits_network_faults() -> None:
    catalog = default_catalog(["solo"])
    kinds = {entry.kind for entry in catalog}
    assert "partition" not in kinds
    assert "drop_messages" not in kinds
    assert "kill_node" in kinds
    with pytest.raises(ValueError, match="at least one"):
        default_catalog([])


def test_generation_is_deterministic_sorted_and_pairs_kills() -> None:
    catalog = default_catalog(NODES)
    first = generate_plan(42, catalog, 60_000_000_000)
    second = generate_plan(42, catalog, 60_000_000_000)
    assert first == second
    assert 1 <= len(first) <= 12
    assert [fault.at_ns for fault in first] == sorted(fault.at_ns for fault in first)

    for index, fault in enumerate(first):
        if fault.kind != "kill_node":
            continue
        node = fault.args["node"]
        restarts = [
            later
            for later in first[index + 1 :]
            if later.kind == "restart_node" and later.args["node"] == node
        ]
        assert restarts
        assert restarts[0].at_ns - fault.at_ns >= 1_000_000


def test_generated_plans_cover_every_positive_weight_kind() -> None:
    catalog = default_catalog(NODES)
    seen: set[str] = set()
    for seed in range(200):
        for fault in generate_plan(seed, catalog, 60_000_000_000):
            seen.add(fault.kind)
    assert seen == {
        "kill_node",
        "restart_node",
        "partition",
        "drop_messages",
        "delay_messages",
        "duplicate_messages",
        "stall_disk",
        "fail_write",
        "clock_skew",
    }
    assert "corrupt_byte" not in seen


def test_generate_plan_honours_max_events_and_custom_catalogs() -> None:
    catalog = [CatalogEntry("clock_skew", 1, lambda rng: {"node": "n", "offset_ns": 1})]
    plan = generate_plan(0, catalog, 1_000, max_events=3)
    assert 1 <= len(plan) <= 3
    assert {fault.kind for fault in plan} == {"clock_skew"}

    with pytest.raises(ValueError, match="positive-weight"):
        generate_plan(0, [CatalogEntry("clock_skew", 0, lambda rng: {})], 1_000)
    with pytest.raises(ValueError, match="max_events"):
        generate_plan(0, catalog, 1_000, max_events=0)
    with pytest.raises(ValueError, match="catalog"):
        generate_plan(0, [], 1_000)


def test_injector_applies_clock_skew_and_logs_fault() -> None:
    world = World(0)
    seen: list[int] = []

    async def worker(node: Node) -> None:
        await world.loop.sleep(10_000_000)
        seen.append(node.now())

    world.add_node("n", worker)
    plan = [Fault(5_000_000, "clock_skew", {"node": "n", "offset_ns": 1_000})]
    world.loop.spawn(inject_plan(world, plan), name="faults", node="")
    assert world.loop.run(until_ns=100_000_000, max_events=1_000) == "idle"

    assert seen == [10_001_000]
    faults = [event for event in world.trace.events if event.kind == "fault"]
    assert len(faults) == 1
    assert faults[0].t_ns == 5_000_000
    assert faults[0].detail["fault_kind"] == "clock_skew"
    assert faults[0].detail["at_ns"] == 5_000_000


def test_injector_kills_and_restarts_a_node() -> None:
    world = World(1)
    generations: list[int] = []

    async def worker(node: Node) -> None:
        generations.append(node.generation)
        await world.loop.sleep(1_000_000_000)

    node = world.add_node("n", worker)
    plan = [
        Fault(2_000_000, "kill_node", {"node": "n"}),
        Fault(4_000_000, "restart_node", {"node": "n"}),
    ]
    world.loop.spawn(inject_plan(world, plan), name="faults", node="")
    world.loop.run(until_ns=20_000_000, max_events=1_000)

    assert generations == [0, 1]
    assert not node.alive
    assert world.nodes["n"].alive
    assert world.nodes["n"].generation == 1
    kinds = [event.kind for event in world.trace.events]
    assert "node_kill" in kinds
    assert "node_restart" in kinds


def test_restart_of_an_alive_node_is_ignored() -> None:
    world = World(2)

    async def worker(node: Node) -> None:
        await world.loop.sleep(1_000_000)

    world.add_node("n", worker)
    apply_fault(world, Fault(0, "restart_node", {"node": "n"}))
    assert world.nodes["n"].generation == 0
    for task in world.loop.tasks:
        task.cancel()


def test_partition_blocks_delivery_until_the_injector_heals_it() -> None:
    world = World(3)
    received: list[bytes] = []

    async def receiver(node: Node) -> None:
        for _ in range(2):
            received.append((await world.net.recv("b")).payload)

    async def sender(node: Node) -> None:
        await world.loop.sleep(2_000_000)
        world.net.send("a", "b", b"blocked")
        await world.loop.sleep(58_000_000)
        world.net.send("a", "b", b"allowed")

    world.add_node("a", sender)
    world.add_node("b", receiver)
    plan = [
        Fault(
            1_000_000,
            "partition",
            {
                "group_a": ["a"],
                "group_b": ["b"],
                "duration_ns": 50_000_000,
            },
        )
    ]
    world.loop.spawn(inject_plan(world, plan), name="faults", node="")
    assert world.loop.run(until_ns=100_000_000, max_events=1_000) == "idle"

    assert received == [b"allowed"]
    drops = [event for event in world.trace.events if event.kind == "drop"]
    assert [event.detail["reason"] for event in drops] == ["partition"]
    healed = [
        event
        for event in world.trace.events
        if event.detail.get("action") == "partition_healed"
    ]
    assert len(healed) == 1


def test_stall_disk_is_bounded_by_its_duration() -> None:
    world = World(4)
    times: list[int] = []

    async def worker(node: Node) -> None:
        await world.loop.sleep(2_000_000)
        await node.disk.write("/f", b"a")
        times.append(world.loop.now_ns)
        await world.loop.sleep(5_000_000)
        await node.disk.write("/f", b"b")
        times.append(world.loop.now_ns)

    world.add_node("n", worker)
    plan = [Fault(1_000_000, "stall_disk", {"node": "n", "duration_ns": 3_000_000})]
    world.loop.spawn(inject_plan(world, plan), name="faults", node="")
    assert world.loop.run(until_ns=100_000_000, max_events=1_000) == "idle"

    assert times == [5_000_000, 10_000_000]
    assert world.disks["n"].stall_ns == 0


def test_fail_write_and_corrupt_byte_apply_to_the_target_disk() -> None:
    world = World(5)
    results: dict[str, Any] = {}

    async def worker(node: Node) -> None:
        await node.disk.write("/f", b"abc")
        await node.disk.fsync("/f")
        await world.loop.sleep(2_000_000)
        results["data"] = await node.disk.read("/f")

    world.add_node("n", worker)

    async def fail_then_recover() -> None:
        await world.loop.sleep(1_000_000)
        apply_fault(world, Fault(0, "fail_write", {"node": "n", "count": 1}))
        try:
            await world.nodes["n"].disk.write("/g", b"x")
        except OSError as exc:
            results["error"] = str(exc)
        apply_fault(world, Fault(0, "corrupt_byte", {"node": "n", "path": "/f"}))

    world.loop.spawn(fail_then_recover(), name="control", node="n")
    world.loop.run(until_ns=100_000_000, max_events=1_000)

    assert results["error"] == "injected disk write failure"
    assert results["data"] != b"abc"


def test_missing_nodes_and_paths_are_skipped() -> None:
    world = World(6)
    apply_fault(world, Fault(0, "kill_node", {"node": "missing"}))
    apply_fault(world, Fault(0, "clock_skew", {"node": "missing", "offset_ns": 1}))
    apply_fault(world, Fault(0, "stall_disk", {"node": "missing", "duration_ns": 1}))
    apply_fault(world, Fault(0, "fail_write", {"node": "missing", "count": 1}))
    apply_fault(world, Fault(0, "corrupt_byte", {"node": "missing", "path": "/x"}))
