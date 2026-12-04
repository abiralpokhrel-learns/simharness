"""Resolve ``consumer_sink`` or ``module:Class`` scenario specifications."""

from __future__ import annotations

import importlib
from typing import cast

from simharness.runner import Scenario

BUILTIN_SCENARIOS = frozenset({"consumer_sink"})


def resolve_scenario(spec: str, bug: str | None = None) -> Scenario:
    """Build a scenario from a built-in name or ``module:Class`` reference."""
    if not isinstance(spec, str) or not spec:
        raise ValueError("scenario must be a non-empty string")
    if spec in BUILTIN_SCENARIOS:
        from consumer_sink import ConsumerSinkScenario

        return ConsumerSinkScenario(bug or "correct")

    if ":" not in spec:
        raise ValueError(
            f"unknown scenario {spec!r}; use consumer_sink or module:Class"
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
    try:
        instance = scenario_type(bug=bug) if bug is not None else scenario_type()
    except TypeError as exc:
        suffix = " with --bug" if bug is not None else ""
        raise ValueError(f"cannot construct scenario {spec!r}{suffix}: {exc}") from exc
    for attribute in ("name", "setup", "invariants", "final_state"):
        if not hasattr(instance, attribute):
            raise ValueError(f"{spec!r} is not a Scenario: missing {attribute}")
    return cast(Scenario, instance)
