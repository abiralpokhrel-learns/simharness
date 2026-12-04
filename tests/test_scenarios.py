"""Scenario specification resolution."""

from __future__ import annotations

import pytest

from consumer_sink import ConsumerSinkScenario
from simharness.scenarios import resolve_scenario


class NotAScenario:
    pass


def test_builtin_consumer_sink_defaults_to_correct() -> None:
    scenario = resolve_scenario("consumer_sink")
    assert isinstance(scenario, ConsumerSinkScenario)
    assert scenario.bug == "correct"


def test_builtin_consumer_sink_accepts_a_bug() -> None:
    scenario = resolve_scenario("consumer_sink", "commit_before_write")
    assert isinstance(scenario, ConsumerSinkScenario)
    assert scenario.bug == "commit_before_write"


def test_module_class_reference_resolves() -> None:
    scenario = resolve_scenario(
        "consumer_sink.scenario:ConsumerSinkScenario", "non_idempotent_write"
    )
    assert isinstance(scenario, ConsumerSinkScenario)
    assert scenario.bug == "non_idempotent_write"


def test_bad_specs_and_classes_are_rejected() -> None:
    with pytest.raises(ValueError, match="unknown scenario"):
        resolve_scenario("not-a-scenario")
    with pytest.raises(ValueError, match="cannot import"):
        resolve_scenario("missing_scenario_module_xyz:Thing")
    with pytest.raises(ValueError, match="does not name a class"):
        resolve_scenario("simharness.runner:run")
    with pytest.raises(ValueError, match="unknown bug"):
        resolve_scenario("consumer_sink", "meteor")


def test_non_scenario_class_is_rejected() -> None:
    with pytest.raises(ValueError, match="missing name"):
        resolve_scenario(f"{__name__}:NotAScenario")


def test_bug_argument_for_a_class_without_one_is_rejected() -> None:
    with pytest.raises(ValueError, match="with --bug"):
        resolve_scenario(f"{__name__}:NotAScenario", "x")
