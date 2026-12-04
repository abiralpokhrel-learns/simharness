"""Force a deterministic hash seed for the whole test process."""

from __future__ import annotations

import os
import subprocess
import sys


def _reexec_with_hash_seed() -> None:
    if os.environ.get("PYTHONHASHSEED") == "0":
        return
    env = dict(os.environ)
    env["PYTHONHASHSEED"] = "0"
    command = [sys.executable, "-m", "pytest", *sys.argv[1:]]
    raise SystemExit(subprocess.call(command, env=env))


_reexec_with_hash_seed()
