"""Command-line interface for simharness."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

from simharness import __version__


def build_parser() -> argparse.ArgumentParser:
    """Build the top-level argument parser."""
    parser = argparse.ArgumentParser(
        prog="simharness",
        description="Deterministic simulation harness for data-pipeline logic.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CLI. Subcommands are added in later milestones."""
    parser = build_parser()
    parser.parse_args(argv)
    return 0


if __name__ == "__main__":
    sys.exit(main())
