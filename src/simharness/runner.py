"""Scenario protocol, run(), run_many() and RunResult."""

from __future__ import annotations

import os
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
from typing import Any, Protocol

from simharness.faults import (
    Fault,
    default_catalog,
    generate_plan,
    inject_plan,
    normalize_plan,
)
from simharness.guards import sim_guards
from simharness.trace import canonical_json
from simharness.verify import Invariant, Violation
from simharness.world import World

DEFAULT_DURATION_NS = 60_000_000_000
DEFAULT_MAX_EVENTS = 200_000


class Scenario(Protocol):
    """A deterministic workload that can be run, verified and replayed."""

    name: str

    def setup(self, world: World) -> None: ...

    def invariants(self, world: World) -> list[Invariant]: ...

    def final_state(self, world: World) -> dict[str, Any]: ...


@dataclass(frozen=True)
class RunResult:
    seed: int
    plan: list[dict[str, Any]]
    trace_hash: str
    events: int
    stop_reason: str
    violations: list[Violation]
    final_state_hash: str


def _require_hash_seed() -> None:
    if os.environ.get("PYTHONHASHSEED") != "0":
        raise RuntimeError(
            "PYTHONHASHSEED must be set to 0 for deterministic runs; "
            "set it in the environment or use the simharness CLI"
        )


def _task_crash_violations(world: World) -> list[Violation]:
    violations: list[Violation] = []
    for event in world.trace.events:
        if event.kind == "sched" and event.detail.get("action") == "crash":
            task = str(event.detail.get("task", "?"))
            error = str(event.detail.get("error", "?"))
            message = str(event.detail.get("message", ""))
            violations.append(
                Violation(
                    invariant="task_crashed",
                    message=f"task {task!r} crashed with {error}: {message}",
                    evidence=dict(event.detail),
                )
            )
    return violations


def _execute(
    scenario: Scenario,
    seed: int,
    plan: Sequence[Mapping[str, Any]] | None = None,
    *,
    duration_ns: int = DEFAULT_DURATION_NS,
    max_events: int = DEFAULT_MAX_EVENTS,
) -> tuple[World, RunResult]:
    _require_hash_seed()
    with sim_guards():
        world = World(seed)
        scenario.setup(world)
        if plan is None:
            faults = generate_plan(
                seed,
                default_catalog(tuple(world.nodes)),
                duration_ns,
            )
        else:
            faults = normalize_plan(plan)
        plan_list = [fault.to_json() for fault in faults]
        _spawn_injector(world, faults)
        stop_reason = world.loop.run(duration_ns, max_events)
        state = scenario.final_state(world)
        violations = _task_crash_violations(world)
        for invariant in scenario.invariants(world):
            violations.extend(invariant.check(state))
        final_state_hash = sha256(canonical_json(state).encode("ascii")).hexdigest()
        result = RunResult(
            seed=seed,
            plan=plan_list,
            trace_hash=world.trace.hash,
            events=len(world.trace.events),
            stop_reason=stop_reason,
            violations=violations,
            final_state_hash=final_state_hash,
        )
    return world, result


def _spawn_injector(world: World, faults: list[Fault]) -> None:
    if faults:
        world.loop.spawn(inject_plan(world, faults), name="faults", node="")


def run(
    scenario: Scenario,
    seed: int,
    plan: Sequence[Mapping[str, Any]] | None = None,
    *,
    duration_ns: int = DEFAULT_DURATION_NS,
    max_events: int = DEFAULT_MAX_EVENTS,
) -> RunResult:
    """Run one scenario from a clean world and verify its invariants."""
    _, result = _execute(
        scenario,
        seed,
        plan,
        duration_ns=duration_ns,
        max_events=max_events,
    )
    return result


def run_many(
    scenario: Scenario,
    seeds: Iterable[int],
    **kw: Any,
) -> Iterator[RunResult]:
    """Run seeds sequentially, yielding results in ascending seed order."""
    for seed in sorted(seeds):
        yield run(scenario, seed, **kw)
