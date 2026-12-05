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
        {
            "time",
            "time_ns",
            "monotonic",
            "monotonic_ns",
            "perf_counter",
            "perf_counter_ns",
            "process_time",
            "process_time_ns",
            "thread_time",
            "thread_time_ns",
            "clock_gettime",
            "clock_gettime_ns",
            "sleep",
        }
    ),
    "random": frozenset(
        {
            "random",
            "randint",
            "choice",
            "choices",
            "shuffle",
            "randrange",
            "uniform",
            "triangular",
            "sample",
            "getrandbits",
            "seed",
            "gauss",
            "normalvariate",
            "lognormvariate",
            "expovariate",
            "vonmisesvariate",
            "gammavariate",
            "betavariate",
            "paretovariate",
            "weibullvariate",
            "SystemRandom",
        }
    ),
    "os": frozenset({"urandom"}),
    "uuid": frozenset({"uuid1", "uuid4"}),
    "socket": frozenset(
        {"socket", "socketpair", "create_connection", "create_server", "fromfd"}
    ),
    "threading": frozenset({"Thread"}),
    "subprocess": frozenset({"Popen"}),
})

FORBIDDEN_CALLS: frozenset[str] = frozenset(
    f"{module}.{name}"
    for module, names in FORBIDDEN_MODULE_CALLS.items()
    for name in names
)

_DATETIME_CALLS = frozenset({"now", "utcnow", "today"})

_PATHLIB_CLASSES = frozenset(
    {
        "Path",
        "PurePath",
        "PosixPath",
        "PurePosixPath",
        "WindowsPath",
        "PureWindowsPath",
    }
)
_PATHLIB_CLASS_CANONICALS = frozenset(f"pathlib.{name}" for name in _PATHLIB_CLASSES)
_PATHLIB_IO_METHODS = frozenset(
    {
        "open",
        "read_text",
        "read_bytes",
        "write_text",
        "write_bytes",
        "touch",
        "mkdir",
        "unlink",
        "rmdir",
        "rename",
        "replace",
        "symlink_to",
        "hardlink_to",
        "link_to",
        "chmod",
        "lchmod",
        "readlink",
        "iterdir",
        "glob",
        "rglob",
        "walk",
        "stat",
        "lstat",
        "exists",
        "is_file",
        "is_dir",
    }
)
# These method names are specific enough that any receiver is treated as a path.
_PATHLIB_UNIQUE_METHODS = frozenset(
    {
        "read_text",
        "read_bytes",
        "write_text",
        "write_bytes",
        "readlink",
        "symlink_to",
        "hardlink_to",
        "link_to",
        "lchmod",
    }
)
_MUTATING_METHODS = frozenset(
    {
        "append",
        "extend",
        "insert",
        "remove",
        "pop",
        "popitem",
        "clear",
        "update",
        "setdefault",
        "add",
        "discard",
        "sort",
        "reverse",
        "difference_update",
        "intersection_update",
        "symmetric_difference_update",
        "seed",
        "__setitem__",
        "__delitem__",
    }
)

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
        # Some forbidden names only exist on some platforms (e.g.
        # ``time.clock_gettime`` is Unix-only). The static lint still flags
        # them everywhere; there is simply nothing to patch at runtime.
        if not hasattr(module, attribute):
            return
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
                if root in FORBIDDEN_MODULE_CALLS or root in {
                    "builtins",
                    "datetime",
                    "pathlib",
                }:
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
                elif module == "pathlib" and alias.name in _PATHLIB_CLASSES:
                    symbol_aliases[alias.asname or alias.name] = f"pathlib.{alias.name}"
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


def _is_pathlib_expr(
    node: ast.AST,
    module_aliases: dict[str, str],
    symbol_aliases: dict[str, str],
    path_names: set[str],
) -> bool:
    if isinstance(node, ast.Name):
        return (
            symbol_aliases.get(node.id) in _PATHLIB_CLASS_CANONICALS
            or node.id in path_names
        )
    if isinstance(node, ast.Call):
        return _is_pathlib_expr(node.func, module_aliases, symbol_aliases, path_names)
    if isinstance(node, ast.Attribute):
        if (
            isinstance(node.value, ast.Name)
            and module_aliases.get(node.value.id) == "pathlib"
            and node.attr in _PATHLIB_CLASSES
        ):
            return True
        return _is_pathlib_expr(node.value, module_aliases, symbol_aliases, path_names)
    if isinstance(node, ast.BinOp):
        return _is_pathlib_expr(
            node.left, module_aliases, symbol_aliases, path_names
        ) or _is_pathlib_expr(node.right, module_aliases, symbol_aliases, path_names)
    return False


class _PathAssignmentCollector(ast.NodeVisitor):
    """Find local names that hold a ``pathlib`` path object."""

    def __init__(
        self, module_aliases: dict[str, str], symbol_aliases: dict[str, str]
    ) -> None:
        self._module_aliases = module_aliases
        self._symbol_aliases = symbol_aliases
        self.names: set[str] = set()

    def _is_path(self, node: ast.AST) -> bool:
        return _is_pathlib_expr(
            node, self._module_aliases, self._symbol_aliases, self.names
        )

    def _record(self, target: ast.AST) -> None:
        if isinstance(target, ast.Name):
            self.names.add(target.id)
        elif isinstance(target, (ast.Tuple, ast.List)):
            for item in target.elts:
                self._record(item)

    def visit_Assign(self, node: ast.Assign) -> None:
        if self._is_path(node.value):
            for target in node.targets:
                self._record(target)
        self.generic_visit(node)

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        if node.value is not None and self._is_path(node.value):
            self._record(node.target)
        self.generic_visit(node)

    def visit_NamedExpr(self, node: ast.NamedExpr) -> None:
        if self._is_path(node.value):
            self._record(node.target)
        self.generic_visit(node)

    def visit_With(self, node: ast.With) -> None:
        for item in node.items:
            if item.optional_vars is not None and self._is_path(item.context_expr):
                self._record(item.optional_vars)
        self.generic_visit(node)

    def visit_AsyncWith(self, node: ast.AsyncWith) -> None:
        for item in node.items:
            if item.optional_vars is not None and self._is_path(item.context_expr):
                self._record(item.optional_vars)
        self.generic_visit(node)


def _call_name(
    node: ast.Call,
    module_aliases: dict[str, str],
    symbol_aliases: dict[str, str],
    path_names: set[str],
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
    if func.attr in _PATHLIB_IO_METHODS and (
        func.attr in _PATHLIB_UNIQUE_METHODS
        or _is_pathlib_expr(base, module_aliases, symbol_aliases, path_names)
    ):
        return f"pathlib.Path.{func.attr}"
    return None


def _root_name(node: ast.AST) -> str | None:
    while isinstance(node, (ast.Subscript, ast.Attribute)):
        node = node.value
    return node.id if isinstance(node, ast.Name) else None


class _ModuleAssignments(ast.NodeVisitor):
    """Collect names assigned at module scope, ignoring functions and classes."""

    def __init__(self) -> None:
        self.names: dict[str, ast.AST] = {}

    def _record(self, target: ast.AST, node: ast.AST) -> None:
        if isinstance(target, ast.Name):
            self.names.setdefault(target.id, node)
        elif isinstance(target, (ast.Tuple, ast.List)):
            for item in target.elts:
                self._record(item, node)

    def visit_Assign(self, node: ast.Assign) -> None:
        for target in node.targets:
            self._record(target, node)
        self.generic_visit(node)

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        if node.value is not None:
            self._record(node.target, node)
        self.generic_visit(node)

    def visit_AugAssign(self, node: ast.AugAssign) -> None:
        self._record(node.target, node)
        self.generic_visit(node)

    def visit_For(self, node: ast.For) -> None:
        self._record(node.target, node)
        self.generic_visit(node)

    def visit_AsyncFor(self, node: ast.AsyncFor) -> None:
        self._record(node.target, node)
        self.generic_visit(node)

    def visit_With(self, node: ast.With) -> None:
        for item in node.items:
            if item.optional_vars is not None:
                self._record(item.optional_vars, node)
        self.generic_visit(node)

    def visit_AsyncWith(self, node: ast.AsyncWith) -> None:
        for item in node.items:
            if item.optional_vars is not None:
                self._record(item.optional_vars, node)
        self.generic_visit(node)

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        return

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        return

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        return


class _GlobalNames(ast.NodeVisitor):
    """Collect ``global`` declarations in one scope, not nested scopes."""

    def __init__(self) -> None:
        self.names: set[str] = set()

    def visit_Global(self, node: ast.Global) -> None:
        self.names.update(node.names)

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        return

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        return

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        return

    def visit_Lambda(self, node: ast.Lambda) -> None:
        return


def _declared_globals(body: list[ast.stmt]) -> set[str]:
    visitor = _GlobalNames()
    for statement in body:
        visitor.visit(statement)
    return visitor.names


class _MutationVisitor(ast.NodeVisitor):
    """Find writes to module-level state and to names declared ``global``."""

    def __init__(self, module_names: set[str]) -> None:
        self._module_names = module_names
        self._globals: list[set[str]] = []
        self.global_writes: dict[str, ast.AST] = {}
        self.module_mutations: set[str] = set()

    def _current_globals(self) -> set[str]:
        return self._globals[-1] if self._globals else set()

    def _mark(self, name: str, node: ast.AST) -> None:
        if name in self._current_globals():
            self.global_writes.setdefault(name, node)
        elif name in self._module_names:
            self.module_mutations.add(name)

    def _check_target(self, target: ast.AST, node: ast.AST, *, mutation: bool) -> None:
        if isinstance(target, ast.Name):
            if target.id in self._current_globals():
                self.global_writes.setdefault(target.id, node)
            elif mutation:
                self._mark(target.id, node)
            return
        if isinstance(target, (ast.Tuple, ast.List)):
            for item in target.elts:
                self._check_target(item, node, mutation=mutation)
            return
        if isinstance(target, (ast.Subscript, ast.Attribute)):
            root = _root_name(target)
            if root is not None:
                self._mark(root, node)

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self._globals.append(_declared_globals(node.body))
        self.generic_visit(node)
        self._globals.pop()

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self._globals.append(_declared_globals(node.body))
        self.generic_visit(node)
        self._globals.pop()

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        self._globals.append(_declared_globals(node.body))
        self.generic_visit(node)
        self._globals.pop()

    def visit_Assign(self, node: ast.Assign) -> None:
        for target in node.targets:
            self._check_target(target, node, mutation=False)
        self.generic_visit(node)

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        if node.value is not None:
            self._check_target(node.target, node, mutation=False)
        self.generic_visit(node)

    def visit_AugAssign(self, node: ast.AugAssign) -> None:
        self._check_target(node.target, node, mutation=True)
        self.generic_visit(node)

    def visit_Delete(self, node: ast.Delete) -> None:
        for target in node.targets:
            self._check_target(target, node, mutation=True)
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        func = node.func
        if isinstance(func, ast.Attribute) and func.attr in _MUTATING_METHODS:
            root = _root_name(func.value)
            if root is not None:
                self._mark(root, node)
        self.generic_visit(node)


def _state_findings(tree: ast.AST, path: Path) -> list[LintFinding]:
    assignments = _ModuleAssignments()
    assignments.visit(tree)
    if not assignments.names:
        return []
    mutations = _MutationVisitor(set(assignments.names))
    mutations.visit(tree)
    findings: list[LintFinding] = []
    for name, node in sorted(mutations.global_writes.items()):
        findings.append(
            _finding(
                path,
                node,
                f"global.{name}",
                f"global write to {name!r} keeps durable state outside ConsumerIO; "
                "use checkpoint()/restore()",
            )
        )
    for name in sorted(mutations.module_mutations):
        if name in mutations.global_writes:
            continue
        findings.append(
            _finding(
                path,
                assignments.names[name],
                f"module_state.{name}",
                f"module-level mutable state {name!r} is used as durable state; "
                "use checkpoint()/restore()",
            )
        )
    return findings


def _is_program_code(path: Path) -> bool:
    """Harness modules, adapters and tests are not lint targets for program rules."""
    parts = path.parts
    if "tests" in parts:
        return False
    if "simharness" in parts and "src" in parts:
        return False
    return not (path.name == "live.py" and "taped_consumer" in parts)


def _lint_tree(tree: ast.AST, path: Path) -> list[LintFinding]:
    module_aliases, symbol_aliases, findings = _collect_imports(tree, path)
    path_names = _PathAssignmentCollector(module_aliases, symbol_aliases)
    path_names.visit(tree)
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        name = _call_name(node, module_aliases, symbol_aliases, path_names.names)
        if name is None:
            continue
        if name == "builtins.open":
            if not _open_writes(node):
                continue
            message = "builtins.open in a write mode is forbidden inside a simulation"
        elif name.startswith("pathlib."):
            message = f"{name} performs direct file I/O inside a simulation"
        else:
            message = f"{name} is nondeterministic inside a simulation"
        findings.append(_finding(path, node, name, message))
    findings.extend(_state_findings(tree, path))
    return sorted(findings, key=lambda item: (item.line, item.column, item.name))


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
    if not _is_program_code(path):
        return []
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
