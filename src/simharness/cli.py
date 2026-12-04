"""Command-line interface for simharness."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

from simharness import __version__
from simharness.guards import LintError, lint_paths


def build_parser() -> argparse.ArgumentParser:
    """Build the top-level argument parser."""
    parser = argparse.ArgumentParser(
        prog="simharness",
        description="Deterministic simulation harness for data-pipeline logic.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    subparsers = parser.add_subparsers(dest="command", metavar="COMMAND")
    lint_parser = subparsers.add_parser(
        "lint", help="flag nondeterministic calls that runtime guards cannot intercept"
    )
    lint_parser.add_argument("paths", nargs="+", metavar="PATH")
    return parser


def _run_lint(paths: Sequence[str]) -> int:
    try:
        findings = lint_paths(paths)
    except LintError as exc:
        sys.stderr.write(f"simharness: {exc}\n")
        return 2
    for finding in findings:
        sys.stderr.write(
            f"{finding.path}:{finding.line}:{finding.column}: "
            f"{finding.message} [{finding.name}]\n"
        )
    return 1 if findings else 0


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CLI."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "lint":
        return _run_lint(list(args.paths))
    parser.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
