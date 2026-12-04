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

    def to_json(self) -> dict[str, Any]:
        """Return a stable JSON-compatible representation."""
        return {
            "seed": self.seed,
            "plan": [dict(fault) for fault in self.plan],
            "trace_hash": self.trace_hash,
            "events": self.events,
            "stop_reason": self.stop_reason,
            "violations": [
                {
                    "invariant": violation.invariant,
                    "message": violation.message,
                    "evidence": violation.evidence,
                }
                for violation in self.violations
            ],
            "final_state_hash": self.final_state_hash,
        }

    @classmethod
    def from_json(cls, value: object) -> RunResult:
        """Build a result from decoded ``results.jsonl`` data."""
        if not isinstance(value, Mapping):
            raise ValueError("RunResult must be a JSON object")
        plan_value = value.get("plan", [])
        if not isinstance(plan_value, list):
            raise ValueError("RunResult plan must be a list")
        plan: list[dict[str, Any]] = []
        for item in plan_value:
            if not isinstance(item, Mapping):
                raise ValueError("RunResult plan entries must be objects")
            plan.append(dict(item))
        violations_value = value.get("violations", [])
        if not isinstance(violations_value, list):
            raise ValueError("RunResult violations must be a list")
        violations: list[Violation] = []
        for item in violations_value:
            if not isinstance(item, Mapping):
                raise ValueError("RunResult violations must be objects")
            invariant = item.get("invariant")
            message = item.get("message")
            evidence = item.get("evidence", {})
            if not isinstance(invariant, str) or not invariant:
                raise ValueError("violation invariant must be a non-empty str")
            if not isinstance(message, str):
                raise ValueError("violation message must be a str")
            if not isinstance(evidence, dict):
                raise ValueError("violation evidence must be an object")
            violations.append(Violation(invariant, message, dict(evidence)))
        seed = value.get("seed")
        events = value.get("events")
        if isinstance(seed, bool) or not isinstance(seed, int):
            raise ValueError("RunResult seed must be an int")
        if isinstance(events, bool) or not isinstance(events, int) or events < 0:
            raise ValueError("RunResult events must be a non-negative int")
        trace_hash = value.get("trace_hash")
        final_state_hash = value.get("final_state_hash")
        stop_reason = value.get("stop_reason")
        if not isinstance(trace_hash, str):
            raise ValueError("RunResult trace_hash must be a str")
        if not isinstance(final_state_hash, str):
            raise ValueError("RunResult final_state_hash must be a str")
        if not isinstance(stop_reason, str):
            raise ValueError("RunResult stop_reason must be a str")
        return cls(
            seed=seed,
            plan=plan,
            trace_hash=trace_hash,
            events=events,
            stop_reason=stop_reason,
            violations=violations,
            final_state_hash=final_state_hash,
        )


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


def _plan_window_ns(scenario: Scenario, duration_ns: int) -> int:
    """Scenarios may shorten the fault-generation window, e.g. a short tape."""
    getter = getattr(scenario, "fault_window_ns", None)
    if not callable(getter):
        return duration_ns
    window = getter()
    if isinstance(window, bool) or not isinstance(window, int) or window < 0:
        raise ValueError("fault_window_ns() must return a non-negative int")
    return min(duration_ns, window)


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
                _plan_window_ns(scenario, duration_ns),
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
