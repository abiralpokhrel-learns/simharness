"""Skeleton-level contract tests for the simharness package."""

from __future__ import annotations

import importlib
import tomllib
from pathlib import Path

import pytest

import simharness

MODULES = (
    "simharness.cli",
    "simharness.disk",
    "simharness.faults",
    "simharness.guards",
    "simharness.incident",
    "simharness.kafka",
    "simharness.loop",
    "simharness.net",
    "simharness.ports",
    "simharness.postgres",
    "simharness.record",
    "simharness.report",
    "simharness.runner",
    "simharness.scenarios",
    "simharness.shrink",
    "simharness.tape",
    "simharness.taped",
    "simharness.trace",
    "simharness.verify",
    "simharness.world",
)

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("module_name", MODULES)
def test_modules_import(module_name: str) -> None:
    assert importlib.import_module(module_name) is not None


def test_version_is_semver() -> None:
    parts = simharness.__version__.split(".")
    assert len(parts) == 3
    assert all(part.isdigit() for part in parts)


def test_pyproject_declares_console_script() -> None:
    data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert data["project"]["scripts"]["simharness"] == "simharness.cli:main"
    assert data["project"]["requires-python"] == ">=3.11"


def test_wheel_ships_the_library_and_the_reference_pipeline() -> None:
    data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    packages = data["tool"]["hatch"]["build"]["targets"]["wheel"]["packages"]
    assert packages == [
        "src/simharness",
        "examples/consumer_sink",
        "examples/taped_consumer",
    ]
    assert data["build-system"]["build-backend"] == "hatchling.build"


def test_determinism_contract_is_present() -> None:
    contract = (ROOT / "DETERMINISM.md").read_text(encoding="utf-8")
    for needle in ("random.Random", "PYTHONHASHSEED=0", "canonical JSON", "NondeterminismError"):
        assert needle in contract
