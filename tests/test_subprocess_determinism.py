"""Determinism must hold across fresh interpreter processes."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

SCRIPT = Path(__file__).with_name("toy_program.py")


def test_seed_42_replays_identically_in_100_subprocesses() -> None:
    env = dict(os.environ)
    env["PYTHONHASHSEED"] = "0"
    hashes: set[str] = set()

    for _ in range(100):
        result = subprocess.run(
            [sys.executable, str(SCRIPT), "42"],
            capture_output=True,
            text=True,
            check=False,
            env=env,
        )
        assert result.returncode == 0, result.stderr
        hashes.add(result.stdout.strip())

    assert len(hashes) == 1
    (trace_hash,) = hashes
    assert len(trace_hash) == 64
    int(trace_hash, 16)
