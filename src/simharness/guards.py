"""Runtime nondeterminism guards and AST-based lint support.

``sim_guards()`` swaps forbidden standard-library entry points for functions that raise
``NondeterminismError``. Runtime patching cannot see names bound before the swap, so
``lint_paths`` statically flags the same calls, including ``from x import y`` forms.
"""

from __future__ import annotations

import ast
import builtins
import datetime
import os
import random
import socket
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType, ModuleType
from typing import Any, NoReturn

FORBIDDEN_MODULE_CALLS: Mapping[str, frozenset[str]] = MappingProxyType({
    "time": frozenset(
        {"time", "time_ns", "monotonic", "monotonic_ns", "perf_counter", "sleep"}
    ),
    "random": frozenset(
        {"random", "randint", "choice", "shuffle", "randrange", "uniform", "sample", "getrandbits"}
    ),
    "os": frozenset({"urandom"}),
    "uuid": frozenset({"uuid1", "uuid4"}),
    "socket": frozenset({"socket"}),
    "threading": frozenset({"Thread"}),
    "subprocess": frozenset({"Popen"}),
})

FORBIDDEN_CALLS: frozenset[str] = frozenset(
    f"{module}.{name}"
    for module, names in FORBIDDEN_MODULE_CALLS.items()
    for name in names
)

_DATETIME_CALLS = frozenset({"now", "utcnow", "today"})

_IGNORED_DIRS = frozenset(
    {
        ".git",
        ".hypothesis",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        ".venv",
        "__pycache__",
        "build",
        "dist",
        "node_modules",
        "venv",
    }
)


class NondeterminismError(RuntimeError):
    """Raised when simulation code calls a real-time or global-randomness API."""

    def __init__(self, name: str, caller_location: str) -> None:
        self.name = name
        self.caller_location = caller_location
        super().__init__(f"nondeterministic call to {name!r} at {caller_location}")


def _fail(name: str) -> NoReturn:
    frame = sys._getframe(2)
    raise NondeterminismError(name, f"{frame.f_code.co_filename}:{frame.f_lineno}")


def _forbidden(name: str) -> Callable[..., NoReturn]:
    def wrapper(*args: Any, **kwargs: Any) -> NoReturn:
        _fail(name)

    return wrapper


def _is_write_mode(mode: str) -> bool:
    return any(flag in mode for flag in "wax+")


class _GuardedDateTime(datetime.datetime):
    @classmethod
    def now(cls, tz: datetime.tzinfo | None = None) -> _GuardedDateTime:
        _fail("datetime.datetime.now")

    @classmethod
    def utcnow(cls) -> _GuardedDateTime:
        _fail("datetime.datetime.utcnow")

    @classmethod
    def today(cls) -> _GuardedDateTime:
        _fail("datetime.datetime.today")


@contextmanager
def sim_guards() -> Iterator[None]:
    """Activate runtime nondeterminism guards for the duration of a simulation."""
    patches: list[tuple[ModuleType, str, object]] = []
    original_open = builtins.open

    def guarded_open(
        file: Any, mode: str = "r", *args: Any, **kwargs: Any
    ) -> Any:
        if _is_write_mode(mode):
            _fail("builtins.open")
        return original_open(file, mode, *args, **kwargs)

    def patch(module: ModuleType, attribute: str, replacement: object) -> None:
        patches.append((module, attribute, getattr(module, attribute)))
        setattr(module, attribute, replacement)

    modules = {
        "time": time,
        "random": random,
        "os": os,
        "uuid": uuid,
        "socket": socket,
        "threading": threading,
        "subprocess": subprocess,
    }
    for module_name, names in FORBIDDEN_MODULE_CALLS.items():
        module = modules[module_name]
        for name in sorted(names):
            patch(module, name, _forbidden(f"{module_name}.{name}"))

    patch(builtins, "open", guarded_open)
    patch(datetime, "datetime", _GuardedDateTime)
    try:
        yield
    finally:
        for module, attribute, original in reversed(patches):
            setattr(module, attribute, original)


@dataclass(frozen=True)
class LintFinding:
    """One forbidden nondeterministic call or import found by the AST linter."""

    path: str
    line: int
    column: int
    name: str
    message: str


class LintError(Exception):
    """Raised when lint input cannot be read or parsed."""


def _finding(path: Path, node: ast.AST, name: str, message: str) -> LintFinding:
    return LintFinding(
        path=str(path),
        line=int(getattr(node, "lineno", 1)),
        column=int(getattr(node, "col_offset", 0)) + 1,
        name=name,
        message=message,
    )


def _collect_imports(
    tree: ast.AST, path: Path
) -> tuple[dict[str, str], dict[str, str], list[LintFinding]]:
    module_aliases: dict[str, str] = {}
    symbol_aliases: dict[str, str] = {}
    findings: list[LintFinding] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".")[0]
                if root in FORBIDDEN_MODULE_CALLS or root in {"builtins", "datetime"}:
                    module_aliases[alias.asname or root] = root
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            module = node.module.split(".")[0]
            for alias in node.names:
                if alias.name == "*":
                    if module in FORBIDDEN_MODULE_CALLS:
                        findings.append(
                            _finding(
                                path,
                                alias,
                                f"{module}.*",
                                f"wildcard import from {module} hides forbidden names",
                            )
                        )
                    continue
                canonical = f"{module}.{alias.name}"
                if canonical in FORBIDDEN_CALLS:
                    findings.append(
                        _finding(
                            path,
                            alias,
                            canonical,
                            f"{canonical} is nondeterministic inside a simulation",
                        )
                    )
                    symbol_aliases[alias.asname or alias.name] = canonical
                elif module == "datetime" and alias.name == "datetime":
                    symbol_aliases[alias.asname or "datetime"] = "datetime.datetime"
                elif module == "builtins" and alias.name == "open":
                    symbol_aliases[alias.asname or "open"] = "builtins.open"
    return module_aliases, symbol_aliases, findings


def _open_writes(node: ast.Call) -> bool:
    mode: str | None = "r"
    if len(node.args) >= 2:
        second = node.args[1]
        if isinstance(second, ast.Constant) and isinstance(second.value, str):
            mode = second.value
        else:
            return True
    for keyword in node.keywords:
        if keyword.arg == "mode":
            if isinstance(keyword.value, ast.Constant) and isinstance(keyword.value.value, str):
                mode = keyword.value.value
            else:
                return True
    return mode is not None and _is_write_mode(mode)


def _call_name(
    node: ast.Call, module_aliases: dict[str, str], symbol_aliases: dict[str, str]
) -> str | None:
    func = node.func
    if isinstance(func, ast.Name):
        canonical = symbol_aliases.get(func.id)
        if canonical in FORBIDDEN_CALLS:
            return canonical
        if func.id == "open" or canonical == "builtins.open":
            return "builtins.open"
        return None
    if not isinstance(func, ast.Attribute):
        return None

    base = func.value
    if isinstance(base, ast.Name):
        canonical = symbol_aliases.get(base.id)
        if canonical == "datetime.datetime" and func.attr in _DATETIME_CALLS:
            return f"datetime.datetime.{func.attr}"
        module = module_aliases.get(base.id)
        if module is not None:
            candidate = f"{module}.{func.attr}"
            if candidate in FORBIDDEN_CALLS:
                return candidate
            if module == "builtins" and func.attr == "open":
                return "builtins.open"
    if (
        isinstance(base, ast.Attribute)
        and base.attr == "datetime"
        and isinstance(base.value, ast.Name)
        and module_aliases.get(base.value.id) == "datetime"
        and func.attr in _DATETIME_CALLS
    ):
        return f"datetime.datetime.{func.attr}"
    return None


def _lint_tree(tree: ast.AST, path: Path) -> list[LintFinding]:
    module_aliases, symbol_aliases, findings = _collect_imports(tree, path)
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        name = _call_name(node, module_aliases, symbol_aliases)
        if name is None:
            continue
        if name == "builtins.open":
            if not _open_writes(node):
                continue
            message = "builtins.open in a write mode is forbidden inside a simulation"
        else:
            message = f"{name} is nondeterministic inside a simulation"
        findings.append(_finding(path, node, name, message))
    return findings


def lint_file(path: Path) -> list[LintFinding]:
    """Lint one Python file."""
    try:
        source = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise LintError(f"cannot read {path}: {exc}") from exc
    try:
        tree = ast.parse(source, filename=str(path))
    except SyntaxError as exc:
        line = exc.lineno or 1
        raise LintError(f"{path}:{line}: syntax error: {exc.msg}") from exc
    return _lint_tree(tree, path)


def _iter_python_files(root: Path) -> list[Path]:
    files: list[Path] = []
    for candidate in sorted(root.rglob("*.py")):
        relative_parts = candidate.relative_to(root).parts
        if any(part in _IGNORED_DIRS for part in relative_parts):
            continue
        files.append(candidate)
    return files


def lint_paths(paths: Sequence[str | Path]) -> list[LintFinding]:
    """Lint files and directories, returning findings sorted by location."""
    files: set[Path] = set()
    for raw in paths:
        path = Path(raw)
        if not path.exists():
            raise LintError(f"path does not exist: {path}")
        if path.is_dir():
            files.update(_iter_python_files(path))
        else:
            files.add(path)

    findings: list[LintFinding] = []
    for path in sorted(files, key=lambda item: str(item.resolve())):
        findings.extend(lint_file(path))
    return sorted(findings, key=lambda item: (item.path, item.line, item.column, item.name))
