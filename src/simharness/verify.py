"""Invariant protocol, violations and user-defined checks."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol, TypeAlias


@dataclass(frozen=True)
class Violation:
    """One invariant failure with machine-readable evidence."""

    invariant: str
    message: str
    evidence: dict[str, Any]


class Invariant(Protocol):
    """A named check over a run's final state."""

    name: str

    def check(self, state: dict[str, Any]) -> list[Violation]: ...


CheckResult: TypeAlias = bool | list[Violation]
CheckFn: TypeAlias = Callable[[dict[str, Any]], CheckResult]


class FunctionInvariant:
    """An invariant backed by a user-supplied function."""

    def __init__(self, name: str, check: CheckFn) -> None:
        self.name = name
        self._check = check

    def check(self, state: dict[str, Any]) -> list[Violation]:
        result = self._check(state)
        if isinstance(result, bool):
            if result:
                return []
            return [Violation(self.name, f"assertion failed: {self.name}", {})]
        return list(result)


def that(name: str, fn: CheckFn) -> Invariant:
    """Build an invariant from a function returning a bool or a list of violations."""
    if not name:
        raise ValueError("invariant name must be non-empty")
    return FunctionInvariant(name, fn)
