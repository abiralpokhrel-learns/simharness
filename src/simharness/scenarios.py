"""Resolve built-in scenarios, tapes, or ``module:Class`` specifications."""

from __future__ import annotations

import importlib
from collections.abc import Sequence
from pathlib import Path
from typing import Any, cast

from simharness.incident import IncidentRow
from simharness.runner import Scenario
from simharness.tape import Tape

BUILTIN_SCENARIOS = frozenset({"consumer_sink", "taped_consumer"})
TapeSpec = str | Path | Tape


def resolve_scenario(
    spec: str,
    bug: str | None = None,
    *,
    incident: Sequence[IncidentRow] | None = None,
    tape: TapeSpec | None = None,
) -> Scenario:
    """Build a scenario from a built-in name or ``module:Class`` reference."""
    if not isinstance(spec, str) or not spec:
        raise ValueError("scenario must be a non-empty string")
    if spec == "taped_consumer":
        return _resolve_taped(bug, tape)
    if spec in BUILTIN_SCENARIOS:
        from consumer_sink import ConsumerSinkScenario

        return ConsumerSinkScenario(bug or "correct", incident=incident)

    if ":" not in spec:
        raise ValueError(
            f"unknown scenario {spec!r}; use consumer_sink, taped_consumer or module:Class"
        )
    module_name, class_name = spec.rsplit(":", 1)
    if not module_name or not class_name:
        raise ValueError(f"invalid scenario reference: {spec!r}")
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise ValueError(f"cannot import scenario module {module_name!r}: {exc}") from exc
    scenario_type = getattr(module, class_name, None)
    if not isinstance(scenario_type, type):
        raise ValueError(f"{spec!r} does not name a class")
    kwargs: dict[str, Any] = {}
    if bug is not None:
        kwargs["bug"] = bug
    if incident is not None:
        kwargs["incident"] = list(incident)
    try:
        instance = scenario_type(**kwargs)
    except TypeError as exc:
        suffix = ""
        if bug is not None:
            suffix += " with --bug"
        if incident is not None:
            suffix += " with incident"
        raise ValueError(f"cannot construct scenario {spec!r}{suffix}: {exc}") from exc
    for attribute in ("name", "setup", "invariants", "final_state"):
        if not hasattr(instance, attribute):
            raise ValueError(f"{spec!r} is not a Scenario: missing {attribute}")
    return cast(Scenario, instance)


def _import_class(ref: str, kind: str) -> type[Any]:
    module_name, separator, class_name = ref.partition(":")
    if not separator or not module_name or not class_name:
        raise ValueError(f"invalid tape {kind} reference: {ref!r}")
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise ValueError(
            f"cannot import tape {kind} module {module_name!r}: {exc}"
        ) from exc
    value = getattr(module, class_name, None)
    if not isinstance(value, type):
        raise ValueError(f"tape {kind} {ref!r} does not name a class")
    return value


def _resolve_taped(bug: str | None, tape_spec: TapeSpec | None) -> Scenario:
    if tape_spec is None:
        raise ValueError("taped_consumer requires --tape FILE")
    from simharness.taped import TapeScenario

    tape = tape_spec if isinstance(tape_spec, Tape) else Tape.load(tape_spec)
    if tape.projector is None:
        raise ValueError("tape does not name a projector")
    program_type = _import_class(tape.program, "program")
    projector_type = _import_class(tape.projector, "projector")
    kwargs: dict[str, Any] = {}
    if bug is not None:
        kwargs["bug"] = bug
    try:
        program = program_type(**kwargs)
    except TypeError as exc:
        raise ValueError(
            f"cannot construct tape program {tape.program!r}: {exc}"
        ) from exc
    return TapeScenario(tape, program, projector_type())
