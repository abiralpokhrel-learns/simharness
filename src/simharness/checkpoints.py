"""Durable checkpoint files used by recording adapters.

A checkpoint is one key/value pair of bytes. This module maps a key to a safe,
deterministic filename and writes values atomically (temporary file, fsync,
rename, directory fsync) so a crash cannot leave a half-written checkpoint.
"""

from __future__ import annotations

import contextlib
import os
import tempfile
from pathlib import Path
from urllib.parse import quote

CHECKPOINT_SUFFIX = ".checkpoints"


def checkpoint_directory(tape_path: str | Path) -> Path:
    """Return the ``<tape>.checkpoints/`` directory next to a tape."""
    return Path(str(tape_path) + CHECKPOINT_SUFFIX)


def checkpoint_filename(key: str) -> str:
    """Map a checkpoint key to one file name without path traversal."""
    if not isinstance(key, str) or not key:
        raise ValueError("checkpoint key must be a non-empty str")
    encoded = quote(key, safe="")
    if encoded in {".", ".."}:
        return encoded.replace(".", "%2E")
    return encoded


def checkpoint_file(directory: str | Path, key: str) -> Path:
    """Return the file that stores ``key`` in ``directory``."""
    return Path(directory) / checkpoint_filename(key)


def atomic_write_bytes(path: str | Path, value: bytes) -> None:
    """Write ``value`` to ``path`` atomically and durably."""
    if not isinstance(value, bytes):
        raise TypeError("checkpoint value must be bytes")
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{target.name}.", dir=str(target.parent)
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(value)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
        _fsync_directory(target.parent)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            temporary.unlink()
        raise


def read_checkpoint(path: str | Path) -> bytes | None:
    """Read one checkpoint file, returning ``None`` when it does not exist."""
    try:
        return Path(path).read_bytes()
    except FileNotFoundError:
        return None


def _fsync_directory(directory: Path) -> None:
    if os.name == "nt":
        # Windows cannot open a directory to fsync it; the file fsync in
        # ``atomic_write_bytes`` is the durability guarantee there.
        return
    descriptor = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
