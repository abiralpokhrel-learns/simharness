"""Simulated per-node disk with durable and pending layers and crash policies.

Writes are acknowledged into an ordered pending list and become durable only on ``fsync``.
Reads see durable bytes plus pending writes, but a crash applies the configured policy to
the pending list using the ``disk`` RNG stream.
"""

from __future__ import annotations

from dataclasses import dataclass

from simharness.loop import SimLoop

CRASH_POLICIES = frozenset({"lose_all", "keep_all", "random_each", "torn"})


@dataclass(frozen=True)
class _PendingWrite:
    path: str
    data: bytes
    offset: int | None
    append: bool


def _apply_write(content: bytes, write: _PendingWrite) -> bytes:
    if write.append:
        return content + write.data
    if write.offset is None:
        return write.data
    if write.offset > len(content):
        content = content + b"\x00" * (write.offset - len(content))
    end = write.offset + len(write.data)
    return content[: write.offset] + write.data + content[end:]


def _require_data(data: object) -> bytes:
    if not isinstance(data, bytes):
        raise TypeError("data must be bytes")
    return data


class SimDisk:
    """A single node's simulated disk."""

    def __init__(
        self,
        loop: SimLoop,
        node: str,
        *,
        crash_policy: str = "random_each",
    ) -> None:
        if crash_policy not in CRASH_POLICIES:
            raise ValueError(f"unknown crash policy: {crash_policy!r}")
        self._loop = loop
        self.node = node
        self.crash_policy = crash_policy
        self._durable: dict[str, bytes] = {}
        self._pending: list[_PendingWrite] = []
        self._stall_ns = 0
        self._fail_writes = 0

    @property
    def pending_count(self) -> int:
        return len(self._pending)

    @property
    def stall_ns(self) -> int:
        """Current per-operation virtual stall, in nanoseconds."""
        return self._stall_ns

    @property
    def durable_paths(self) -> tuple[str, ...]:
        """Durable paths in sorted order."""
        return tuple(sorted(self._durable))

    def stall(self, ns: int) -> None:
        """Make every subsequent disk operation sleep for ``ns`` virtual nanoseconds."""
        if isinstance(ns, bool) or not isinstance(ns, int):
            raise TypeError("ns must be an int")
        if ns < 0:
            raise ValueError("ns must be non-negative")
        self._stall_ns = ns

    def fail_writes(self, count: int) -> None:
        """Make the next ``count`` writes fail with OSError."""
        if isinstance(count, bool) or not isinstance(count, int):
            raise TypeError("count must be an int")
        if count < 0:
            raise ValueError("count must be non-negative")
        self._fail_writes = count

    async def write(self, path: str, data: bytes, offset: int | None = None) -> None:
        """Write bytes, replacing the file or overwriting at an offset if given."""
        _require_data(data)
        if offset is not None:
            if isinstance(offset, bool) or not isinstance(offset, int):
                raise TypeError("offset must be an int or None")
            if offset < 0:
                raise ValueError("offset must be non-negative")
        await self._before_operation()
        if self._fail_writes > 0:
            self._fail_writes -= 1
            self._loop.log(
                "disk_write",
                node=self.node,
                path=path,
                bytes=len(data),
                offset=offset,
                append=False,
                ok=False,
            )
            raise OSError("injected disk write failure")
        self._pending.append(_PendingWrite(path=path, data=data, offset=offset, append=False))
        self._loop.log(
            "disk_write",
            node=self.node,
            path=path,
            bytes=len(data),
            offset=offset,
            append=False,
            ok=True,
        )

    async def append(self, path: str, data: bytes) -> None:
        """Append bytes to a file."""
        _require_data(data)
        await self._before_operation()
        if self._fail_writes > 0:
            self._fail_writes -= 1
            self._loop.log(
                "disk_write",
                node=self.node,
                path=path,
                bytes=len(data),
                offset=None,
                append=True,
                ok=False,
            )
            raise OSError("injected disk write failure")
        self._pending.append(_PendingWrite(path=path, data=data, offset=None, append=True))
        self._loop.log(
            "disk_write",
            node=self.node,
            path=path,
            bytes=len(data),
            offset=None,
            append=True,
            ok=True,
        )

    async def fsync(self, path: str) -> None:
        """Move pending writes for one path into durable storage."""
        await self._before_operation()
        if not self._exists(path):
            raise FileNotFoundError(path)
        for write in self._pending:
            if write.path == path:
                self._durable[path] = _apply_write(self._durable.get(path, b""), write)
        self._pending = [write for write in self._pending if write.path != path]
        self._loop.log("disk_fsync", node=self.node, path=path)

    async def read(self, path: str) -> bytes:
        """Read durable bytes plus pending writes."""
        await self._before_operation()
        return self._visible(path)

    async def delete(self, path: str) -> None:
        """Delete a file and any pending writes for it."""
        await self._before_operation()
        if not self._exists(path):
            raise FileNotFoundError(path)
        self._durable.pop(path, None)
        self._pending = [write for write in self._pending if write.path != path]
        self._loop.log(
            "disk_write",
            node=self.node,
            path=path,
            bytes=0,
            offset=None,
            append=False,
            op="delete",
            ok=True,
        )

    def corrupt_byte(self, path: str) -> None:
        """Flip one byte of durable data using the disk RNG stream."""
        if path not in self._durable:
            raise FileNotFoundError(path)
        data = self._durable[path]
        if not data:
            raise ValueError(f"cannot corrupt an empty file: {path}")
        index = self._loop.rng("disk").randrange(len(data))
        corrupt = bytearray(data)
        corrupt[index] ^= 0xFF
        self._durable[path] = bytes(corrupt)

    def snapshot(self) -> dict[str, bytes]:
        """Return every file's visible bytes (durable plus pending writes)."""
        paths: dict[str, None] = dict.fromkeys(self._durable)
        for write in self._pending:
            paths[write.path] = None
        return {path: self._visible(path) for path in sorted(paths)}

    def apply_crash_policy(self) -> None:
        """Apply the configured policy to all pending writes, then clear them."""
        policy = self.crash_policy
        if policy not in CRASH_POLICIES:
            raise ValueError(f"unknown crash policy: {policy!r}")
        pending = self._pending
        if policy == "lose_all":
            kept: list[_PendingWrite] = []
        elif policy == "keep_all":
            kept = list(pending)
        elif policy == "random_each":
            kept = [write for write in pending if self._loop.rng("disk").randrange(2) == 1]
        else:
            kept = self._torn_prefix(pending)

        for write in kept:
            self._durable[write.path] = _apply_write(
                self._durable.get(write.path, b""), write
            )
        self._pending = []
        self._loop.log(
            "disk_crash",
            node=self.node,
            policy=policy,
            pending=len(pending),
            kept=len(kept),
            dropped=len(pending) - len(kept),
        )

    def _torn_prefix(self, pending: list[_PendingWrite]) -> list[_PendingWrite]:
        by_path: dict[str, list[_PendingWrite]] = {}
        for write in pending:
            by_path.setdefault(write.path, []).append(write)
        keep_counts = {
            path: self._loop.rng("disk").randrange(len(writes) + 1)
            for path, writes in sorted(by_path.items())
        }
        seen: dict[str, int] = {}
        kept: list[_PendingWrite] = []
        for write in pending:
            index = seen.get(write.path, 0)
            seen[write.path] = index + 1
            if index < keep_counts[write.path]:
                kept.append(write)
        return kept

    async def _before_operation(self) -> None:
        if self._stall_ns > 0:
            await self._loop.sleep(self._stall_ns)

    def _exists(self, path: str) -> bool:
        return path in self._durable or any(write.path == path for write in self._pending)

    def _visible(self, path: str) -> bytes:
        if not self._exists(path):
            raise FileNotFoundError(path)
        content = self._durable.get(path, b"")
        for write in self._pending:
            if write.path == path:
                content = _apply_write(content, write)
        return content
