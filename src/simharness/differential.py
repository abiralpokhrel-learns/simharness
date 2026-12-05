"""Differential replay and perturbed-clock checks.

A replay is supposed to be a pure function of ``(tape, program, bug variant,
fault plan, seed)``. This module makes that claim executable:

- :meth:`DifferentialRunner.compare` runs a program and a model program over the
  same tape, with the same explicit fault plan (empty by default), and compares
  their projected final states key by key together with their trace hashes.
- :meth:`DifferentialRunner.shifted` replays the same program after shifting
  every recorded delivery time by a fixed delta.
- :meth:`DifferentialRunner.jittered` replays the same program after applying
  deterministic per-delivery jitter drawn from the runner's seed.

Clock perturbations change virtual timestamps, so the perturbation comparison
uses a clock-independent semantic trace hash: scheduler bookkeeping and harness
timing fields are removed, while deliveries, disk operations, application
actions, faults and the stop reason are still hashed. The raw trace hash from
every run is reported alongside it.

No real time or I/O is used here; each run goes through
:class:`~simharness.taped.TapeScenario` and the simulator's virtual clock.
"""

from __future__ import annotations

import importlib
import random
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from hashlib import sha256
from typing import Any, cast

from simharness.faults import Fault, normalize_plan
from simharness.ports import PipelineProgram
from simharness.runner import DEFAULT_DURATION_NS, DEFAULT_MAX_EVENTS, _execute
from simharness.tape import Tape, TapeDelivery, TapeEvent
from simharness.taped import TapeProjector, TapeScenario
from simharness.trace import Event, canonical_json

DEFAULT_SEED = 0


def clock_independent_trace_hash(events: Sequence[Event]) -> str:
    """Hash the semantic trace while ignoring virtual timestamps.

    Delivery times are allowed to move under a perturbed clock, and so is the
    number of scheduler steps needed to reach them (a delivery that used to be
    already due may now require a wake-up). The semantic events -- deliveries,
    disk operations, application actions, faults and the stop reason -- must
    still match exactly. Event kinds, order, nodes and application details are
    committed, so a program that records its own clock reading in a trace detail
    is still detected.
    """
    projected = [
        {
            "kind": event.kind,
            "node": event.node,
            "detail": {
                key: value
                for key, value in event.detail.items()
                if key not in {"at_ns", "applied_ns"}
            },
        }
        for event in events
        if event.kind != "sched"
    ]
    return sha256(canonical_json(projected).encode("ascii")).hexdigest()


@dataclass(frozen=True)
class DifferentialResult:
    """The outcome of a differential or perturbed-clock replay."""

    equal: bool
    first_differing_key: str | None
    baseline_trace_hash: str
    candidate_trace_hash: str
    baseline_raw_trace_hash: str
    candidate_raw_trace_hash: str
    baseline_state: dict[str, Any]
    candidate_state: dict[str, Any]
    mode: str
    suspect: tuple[str, ...] = ()
    message: str = ""

    @property
    def differing_key(self) -> str | None:
        """Alias for :attr:`first_differing_key`."""
        return self.first_differing_key

    @property
    def divergence_key(self) -> str | None:
        """Alias for :attr:`first_differing_key`."""
        return self.first_differing_key

    @property
    def base_trace_hash(self) -> str:
        """Alias for the baseline trace hash."""
        return self.baseline_trace_hash

    @property
    def other_trace_hash(self) -> str:
        """Alias for the candidate trace hash."""
        return self.candidate_trace_hash

    @property
    def trace_hash_a(self) -> str:
        """Alias for the baseline trace hash."""
        return self.baseline_trace_hash

    @property
    def trace_hash_b(self) -> str:
        """Alias for the candidate trace hash."""
        return self.candidate_trace_hash

    @property
    def left_trace_hash(self) -> str:
        """Alias for the baseline trace hash."""
        return self.baseline_trace_hash

    @property
    def right_trace_hash(self) -> str:
        """Alias for the candidate trace hash."""
        return self.candidate_trace_hash

    @property
    def program_trace_hash(self) -> str:
        """The program run's trace hash (baseline in model mode)."""
        return self.baseline_trace_hash

    @property
    def model_trace_hash(self) -> str:
        """The model run's trace hash (candidate in model mode)."""
        return self.candidate_trace_hash

    @property
    def unperturbed_trace_hash(self) -> str:
        """The unperturbed replay's trace hash (baseline in clock mode)."""
        return self.baseline_trace_hash

    @property
    def perturbed_trace_hash(self) -> str:
        """The perturbed replay's trace hash (candidate in clock mode)."""
        return self.candidate_trace_hash

    @property
    def trace_hashes(self) -> tuple[str, str]:
        """Both trace hashes as ``(baseline, candidate)``."""
        return self.baseline_trace_hash, self.candidate_trace_hash

    @property
    def suspect_reason(self) -> str:
        """Human-readable suspect for a perturbed-clock divergence."""
        if not self.suspect:
            return ""
        return "tape nondeterminism inventory: " + ", ".join(self.suspect)

    def to_json(self) -> dict[str, Any]:
        """Return a stable JSON-compatible summary."""
        return {
            "equal": self.equal,
            "first_differing_key": self.first_differing_key,
            "baseline_trace_hash": self.baseline_trace_hash,
            "candidate_trace_hash": self.candidate_trace_hash,
            "baseline_raw_trace_hash": self.baseline_raw_trace_hash,
            "candidate_raw_trace_hash": self.candidate_raw_trace_hash,
            "mode": self.mode,
            "suspect": list(self.suspect),
            "message": self.message,
        }


@dataclass(frozen=True)
class _Run:
    trace_hash: str
    logical_trace_hash: str
    state: dict[str, Any]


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


def resolve_tape_program(tape: Tape) -> tuple[PipelineProgram, TapeProjector]:
    """Instantiate the program and projector named by a tape header."""
    if tape.projector is None:
        raise ValueError("tape does not name a projector")
    program_type = _import_class(tape.program, "program")
    projector_type = _import_class(tape.projector, "projector")
    try:
        program = program_type()
    except TypeError as exc:
        raise ValueError(f"cannot construct tape program {tape.program!r}: {exc}") from exc
    if not callable(getattr(program, "run", None)):
        raise ValueError(f"tape program {tape.program!r} has no run() method")
    projector = projector_type()
    if not callable(projector):
        raise ValueError(f"tape projector {tape.projector!r} is not callable")
    return cast(PipelineProgram, program), cast(TapeProjector, projector)


def _first_differing_key(
    baseline: Mapping[str, Any], candidate: Mapping[str, Any]
) -> str | None:
    for key in sorted(set(baseline) | set(candidate)):
        if key not in baseline or key not in candidate:
            return key
        if canonical_json(baseline[key]) != canonical_json(candidate[key]):
            return key
    return None


def _check_int(value: object, name: str, *, non_negative: bool) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an int")
    if non_negative and value < 0:
        raise ValueError(f"{name} must be non-negative")
    return value


def _shifted_tape(tape: Tape, delta_ns: int) -> Tape:
    return replace(
        tape,
        deliveries=tuple(
            replace(delivery, t_ns=max(0, delivery.t_ns + delta_ns))
            for delivery in tape.deliveries
        ),
        events=tuple(
            replace(event, t_ns=max(0, event.t_ns + delta_ns)) for event in tape.events
        ),
    )


def _jitter_offsets(count: int, bound_ns: int, seed: int) -> list[int]:
    rng = random.Random(f"{seed}:differential:jitter")
    return [rng.randint(-bound_ns, bound_ns) for _ in range(count)]


def _jittered_tape(tape: Tape, bound_ns: int, seed: int) -> Tape:
    total = len(tape.deliveries) + len(tape.events)
    offsets = _jitter_offsets(total, bound_ns, seed)

    deliveries: list[TapeDelivery] = []
    previous = 0
    for index, delivery in enumerate(tape.deliveries):
        when = max(previous, delivery.t_ns + offsets[index], 0)
        deliveries.append(replace(delivery, t_ns=when))
        previous = when

    events: list[TapeEvent] = []
    previous = 0
    event_offset = len(tape.deliveries)
    for index, event in enumerate(tape.events):
        when = max(previous, event.t_ns + offsets[event_offset + index], 0)
        events.append(replace(event, t_ns=when))
        previous = when

    return replace(tape, deliveries=tuple(deliveries), events=tuple(events))


class DifferentialRunner:
    """Execute a program against a tape and compare it with a model or a clock.

    ``program`` and ``model`` are :class:`~simharness.ports.PipelineProgram`
    instances. ``projector`` builds projected final state from a replayed tape,
    its IO and the world; when omitted it is resolved from ``tape.projector``.
    Both runs use the same explicit fault plan (``[]`` when ``plan`` is omitted,
    not a generated plan) and the same seed.
    """

    def __init__(
        self,
        tape: Tape,
        program: PipelineProgram,
        model: PipelineProgram,
        *,
        projector: TapeProjector | None = None,
        seed: int = DEFAULT_SEED,
        plan: Sequence[Mapping[str, Any] | Fault] | None = None,
        duration_ns: int = DEFAULT_DURATION_NS,
        max_events: int = DEFAULT_MAX_EVENTS,
        crash_policy: str = "lose_all",
        stream: str | None = None,
    ) -> None:
        _check_int(seed, "seed", non_negative=True)
        if projector is None:
            _, projector = resolve_tape_program(tape)
        self._tape = tape
        self._program = program
        self._model = model
        self._projector = projector
        self._seed = seed
        self._plan: list[dict[str, Any]] = (
            [] if plan is None else [fault.to_json() for fault in normalize_plan(plan)]
        )
        self._duration_ns = duration_ns
        self._max_events = max_events
        self._crash_policy = crash_policy
        self._stream = stream

    def _run(self, tape: Tape, program: PipelineProgram) -> _Run:
        scenario = TapeScenario(
            tape,
            program,
            self._projector,
            crash_policy=self._crash_policy,
            stream=self._stream,
        )
        world, result = _execute(
            scenario,
            self._seed,
            self._plan,
            duration_ns=self._duration_ns,
            max_events=self._max_events,
        )
        state = scenario.final_state(world)
        return _Run(
            trace_hash=result.trace_hash,
            logical_trace_hash=clock_independent_trace_hash(world.trace.events),
            state=state,
        )

    def _result(
        self,
        baseline: _Run,
        candidate: _Run,
        *,
        mode: str,
        suspect: tuple[str, ...] = (),
    ) -> DifferentialResult:
        differing = _first_differing_key(baseline.state, candidate.state)
        if mode == "model":
            baseline_hash = baseline.trace_hash
            candidate_hash = candidate.trace_hash
        else:
            baseline_hash = baseline.logical_trace_hash
            candidate_hash = candidate.logical_trace_hash
        equal = differing is None and baseline_hash == candidate_hash

        if equal:
            message = "equal"
        elif mode == "model":
            if differing is None:
                message = "modelling bug: program and model trace hashes differ"
            else:
                message = (
                    f"modelling bug: program and model differ at projected key {differing!r}"
                )
        elif differing is None:
            message = "clock perturbation changed the trace hash"
        else:
            message = f"clock perturbation changed projected key {differing!r}"
        if not equal and suspect:
            message += f"; suspect {', '.join(suspect)}"

        return DifferentialResult(
            equal=equal,
            first_differing_key=differing,
            baseline_trace_hash=baseline_hash,
            candidate_trace_hash=candidate_hash,
            baseline_raw_trace_hash=baseline.trace_hash,
            candidate_raw_trace_hash=candidate.trace_hash,
            baseline_state=baseline.state,
            candidate_state=candidate.state,
            mode=mode,
            suspect=suspect,
            message=message,
        )

    def _suspect(self) -> tuple[str, ...]:
        return self._tape.nondeterminism or ("wall_clock",)

    def compare(self) -> DifferentialResult:
        """Run the program and the model on the same tape and compare them."""
        baseline = self._run(self._tape, self._program)
        candidate = self._run(self._tape, self._model)
        return self._result(baseline, candidate, mode="model")

    def shifted(self, delta_ns: int) -> DifferentialResult:
        """Replay with every recorded delivery time shifted by ``delta_ns``."""
        delta = _check_int(delta_ns, "delta_ns", non_negative=False)
        baseline = self._run(self._tape, self._program)
        candidate = self._run(_shifted_tape(self._tape, delta), self._program)
        result = self._result(baseline, candidate, mode="shift")
        if not result.equal:
            return replace(result, suspect=self._suspect())
        return result

    def jittered(self, bound_ns: int) -> DifferentialResult:
        """Replay with deterministic per-delivery jitter within ``bound_ns``."""
        bound = _check_int(bound_ns, "bound_ns", non_negative=True)
        baseline = self._run(self._tape, self._program)
        candidate = self._run(
            _jittered_tape(self._tape, bound, self._seed), self._program
        )
        result = self._result(baseline, candidate, mode="jitter")
        if not result.equal:
            return replace(result, suspect=self._suspect())
        return result

    def perturbed(self, *, shift_ns: int = 0, jitter_ns: int = 0) -> DifferentialResult:
        """Run one perturbation mode: jitter when given, otherwise shift."""
        if jitter_ns:
            return self.jittered(jitter_ns)
        return self.shifted(shift_ns)

    # Short aliases for callers that read the checks as assertions.
    check = compare
    run = compare
    diff = compare
    check_shift = shifted
    check_jitter = jittered
    perturb_shift = shifted
    perturb_jitter = jittered
    compare_shifted = shifted
    compare_jittered = jittered
