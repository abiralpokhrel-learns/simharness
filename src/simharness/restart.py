"""Restartability enforcement: run a program through a kill and compare state.

A program is restartable when its projected final state after a consumer
kill/restart equals the state of an uninterrupted run. Essential state must live
in the sink files or in :meth:`~simharness.ports.ConsumerIO.checkpoint`; anything
held only in Python memory disappears when the node restarts.
"""

from __future__ import annotations

import copy
import importlib
from typing import Any, cast

from simharness.ports import ConsumerIO, PipelineProgram
from simharness.runner import _execute
from simharness.tape import Tape
from simharness.taped import TapeProjector, TapeScenario
from simharness.trace import canonical_json
from simharness.world import World

CONSUMER = "consumer"
KILL_AFTER_DELIVERY_NS = 1
RESTART_DELAY_NS = 1_000_000

ProgramLike = PipelineProgram | type[PipelineProgram]


def _import_class(reference: str, kind: str) -> type[Any]:
    module_name, separator, class_name = reference.partition(":")
    if not separator or not module_name or not class_name:
        raise ValueError(f"invalid tape {kind} reference: {reference!r}")
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise ValueError(
            f"cannot import tape {kind} module {module_name!r}: {exc}"
        ) from exc
    value = getattr(module, class_name, None)
    if not isinstance(value, type):
        raise ValueError(f"tape {kind} {reference!r} does not name a class")
    return value


def resolve_projector(tape: Tape) -> TapeProjector:
    """Instantiate the projector named by a tape header."""
    if tape.projector is None:
        raise ValueError("tape does not name a projector")
    projector_type = _import_class(tape.projector, "projector")
    projector = projector_type()
    if not callable(projector):
        raise ValueError(f"tape projector {tape.projector!r} is not callable")
    return cast(TapeProjector, projector)


def _fresh_program(program: ProgramLike) -> PipelineProgram:
    """Return an independent program instance with its initial state."""
    if isinstance(program, type):
        return program()
    try:
        return copy.deepcopy(program)
    except Exception:
        try:
            return cast(PipelineProgram, cast(Any, type(program))())
        except Exception as exc:
            raise TypeError(
                "assert_restartable needs a program instance that can be copied or "
                "a zero-argument program class"
            ) from exc


class _RestartingProgram:
    """Re-run a fresh copy of the program after each simulated node restart.

    ``TapeScenario`` reuses one program object across restarts. A real process
    restart loses that object, so the check delegates every start to a clean copy
    of the initial program. Otherwise an in-memory bug would survive the kill.
    """

    name = "restart_check_program"

    def __init__(self, template: PipelineProgram) -> None:
        self._template = template

    async def run(self, io: ConsumerIO) -> None:
        await _fresh_program(self._template).run(io)


def _delivery_times(world: World) -> list[int]:
    return [
        event.t_ns
        for event in world.trace.events
        if event.kind == "deliver" and event.node == CONSUMER
    ]


def _first_differing_key(
    expected: dict[str, Any], actual: dict[str, Any]
) -> str | None:
    for key in sorted(set(expected) | set(actual)):
        if key not in expected or key not in actual:
            return key
        if canonical_json(expected[key]) != canonical_json(actual[key]):
            return key
    return None


def assert_restartable(
    program: ProgramLike,
    tape: Tape,
    *,
    kill_at: int,
    seed: int,
) -> None:
    """Assert that ``program`` survives a kill at delivery ``kill_at``.

    The program is run once uninterrupted and once with a ``kill_node`` /
    ``restart_node`` pair just after the chosen delivery. The final projected
    state of both runs must match; otherwise an :class:`AssertionError` names the
    first differing key. ``program`` may be an instance or a zero-argument class.
    """
    if isinstance(kill_at, bool) or not isinstance(kill_at, int):
        raise TypeError("kill_at must be an int")
    if kill_at < 0:
        raise ValueError("kill_at must be non-negative")
    if isinstance(seed, bool) or not isinstance(seed, int):
        raise TypeError("seed must be an int")
    if seed < 0:
        raise ValueError("seed must be non-negative")

    template = _fresh_program(program)
    restarting = _RestartingProgram(template)
    baseline_scenario = TapeScenario(tape, restarting, resolve_projector(tape))
    baseline_world, _baseline_result = _execute(baseline_scenario, seed, [])
    expected = baseline_scenario.final_state(baseline_world)

    delivery_times = _delivery_times(baseline_world)
    if kill_at >= len(delivery_times):
        raise ValueError(
            f"kill_at {kill_at} is outside the {len(delivery_times)} delivery(s) "
            "the program consumed"
        )

    kill_ns = delivery_times[kill_at] + KILL_AFTER_DELIVERY_NS
    plan: list[dict[str, Any]] = [
        {"at_ns": kill_ns, "kind": "kill_node", "args": {"node": CONSUMER}},
        {
            "at_ns": kill_ns + RESTART_DELAY_NS,
            "kind": "restart_node",
            "args": {"node": CONSUMER},
        },
    ]
    crashed_program = _RestartingProgram(template)
    crashed_scenario = TapeScenario(
        tape, crashed_program, resolve_projector(tape)
    )
    crashed_world, _crashed_result = _execute(crashed_scenario, seed, plan)
    actual = crashed_scenario.final_state(crashed_world)

    kinds = {event.kind for event in crashed_world.trace.events}
    if "node_kill" not in kinds or "node_restart" not in kinds:
        raise AssertionError(
            "restart check did not exercise a consumer kill and restart"
        )

    differing = _first_differing_key(expected, actual)
    if differing is not None:
        raise AssertionError(
            f"program is not restartable: after kill at delivery {kill_at} "
            f"(seed {seed}) the final projected state differs at key {differing!r}; "
            "keep essential state in ConsumerIO sink writes or "
            "checkpoint()/restore()"
        )
