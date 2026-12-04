"""SimDisk durability, crash policies and fault hooks."""

from __future__ import annotations

from collections.abc import Coroutine
from typing import Any

import pytest

from simharness.disk import SimDisk
from simharness.loop import SimLoop


def drive(loop: SimLoop, coro: Coroutine[Any, Any, None]) -> None:
    loop.spawn(coro, name="main", node="n")
    assert loop.run(until_ns=1_000_000_000, max_events=10_000) == "idle"


def test_pending_writes_are_visible_and_fsync_persists_them() -> None:
    loop = SimLoop(0)
    disk = SimDisk(loop, "n")
    seen: list[bytes] = []

    async def main() -> None:
        await disk.write("f", b"abc")
        seen.append(await disk.read("f"))
        assert disk.pending_count == 1
        await disk.fsync("f")
        seen.append(await disk.read("f"))
        assert disk.pending_count == 0
        assert disk.durable_paths == ("f",)

    drive(loop, main())
    assert seen == [b"abc", b"abc"]
    kinds = [event.kind for event in loop.trace.events]
    assert "disk_write" in kinds
    assert "disk_fsync" in kinds


def test_offsets_and_appends_compose() -> None:
    loop = SimLoop(1)
    disk = SimDisk(loop, "n")
    seen: list[bytes] = []

    async def main() -> None:
        await disk.write("f", b"abc")
        await disk.write("f", b"Z", offset=1)
        seen.append(await disk.read("f"))
        await disk.write("f", b"!", offset=5)
        seen.append(await disk.read("f"))
        await disk.append("f", b"?")
        seen.append(await disk.read("f"))

    drive(loop, main())
    assert seen == [b"aZc", b"aZc\x00\x00!", b"aZc\x00\x00!?"]


def test_lose_all_discards_pending_writes() -> None:
    loop = SimLoop(2)
    disk = SimDisk(loop, "n", crash_policy="lose_all")
    missing = False

    async def main() -> None:
        nonlocal missing
        await disk.write("f", b"pending")
        disk.apply_crash_policy()
        try:
            await disk.read("f")
        except FileNotFoundError:
            missing = True

    drive(loop, main())
    assert missing
    assert disk.pending_count == 0
    policies = [
        event.detail["policy"] for event in loop.trace.events if event.kind == "disk_crash"
    ]
    assert policies == ["lose_all"]


def test_keep_all_persists_every_pending_write() -> None:
    loop = SimLoop(3)
    disk = SimDisk(loop, "n", crash_policy="keep_all")
    seen: list[bytes] = []

    async def main() -> None:
        await disk.append("log", b"a")
        await disk.append("log", b"b")
        disk.apply_crash_policy()
        seen.append(await disk.read("log"))

    drive(loop, main())
    assert seen == [b"ab"]


def test_fsync_is_per_path() -> None:
    loop = SimLoop(4)
    disk = SimDisk(loop, "n", crash_policy="lose_all")
    f_present = False
    g_missing = False

    async def main() -> None:
        nonlocal f_present, g_missing
        await disk.write("f", b"safe")
        await disk.write("g", b"lost")
        await disk.fsync("f")
        disk.apply_crash_policy()
        f_present = await disk.read("f") == b"safe"
        try:
            await disk.read("g")
        except FileNotFoundError:
            g_missing = True

    drive(loop, main())
    assert f_present
    assert g_missing


def test_random_each_is_mixed_for_seed_zero() -> None:
    loop = SimLoop(0)
    disk = SimDisk(loop, "n", crash_policy="random_each")

    async def main() -> None:
        for index in range(20):
            await disk.write(f"f{index}", b"x")
        disk.apply_crash_policy()

    drive(loop, main())
    kept = len(disk.durable_paths)
    assert 0 < kept < 20


def torn_result(seed: int) -> bytes:
    loop = SimLoop(seed)
    disk = SimDisk(loop, "n", crash_policy="torn")
    result: dict[str, bytes] = {}

    async def main() -> None:
        for digit in b"0123456789":
            await disk.append("log", bytes([digit]))
        disk.apply_crash_policy()
        try:
            result["data"] = await disk.read("log")
        except FileNotFoundError:
            result["data"] = b""

    drive(loop, main())
    return result["data"]


def test_torn_persists_a_prefix() -> None:
    expected = b"0123456789"
    results = [torn_result(seed) for seed in range(5)]
    for content in results:
        assert content == expected[: len(content)]
    assert any(0 < len(content) < len(expected) for content in results)


def test_fail_writes_raises_without_mutating_state() -> None:
    loop = SimLoop(5)
    disk = SimDisk(loop, "n")
    seen: list[bytes] = []

    async def main() -> None:
        disk.fail_writes(3)
        for _ in range(2):
            with pytest.raises(OSError, match="injected"):
                await disk.write("f", b"bad")
        with pytest.raises(OSError, match="injected"):
            await disk.append("f", b"bad")
        disk.fail_writes(0)
        await disk.write("f", b"good")
        seen.append(await disk.read("f"))

    drive(loop, main())
    assert seen == [b"good"]
    assert disk.pending_count == 1


def test_stall_delays_disk_operations_in_virtual_time() -> None:
    loop = SimLoop(6)
    disk = SimDisk(loop, "n")
    times: list[int] = []

    async def main() -> None:
        disk.stall(5)
        await disk.write("f", b"a")
        times.append(loop.now_ns)
        await disk.read("f")
        times.append(loop.now_ns)
        disk.stall(0)
        await disk.write("f", b"b")
        times.append(loop.now_ns)

    drive(loop, main())
    assert times == [5, 10, 10]


def test_corrupt_byte_flips_exactly_one_durable_byte() -> None:
    loop = SimLoop(7)
    disk = SimDisk(loop, "n")
    seen: list[bytes] = []

    async def main() -> None:
        await disk.write("f", b"\x00\x00\x00")
        await disk.fsync("f")
        disk.corrupt_byte("f")
        seen.append(await disk.read("f"))

    drive(loop, main())
    original = b"\x00\x00\x00"
    corrupted = seen[0]
    assert len(corrupted) == len(original)
    assert sum(left != right for left, right in zip(original, corrupted, strict=True)) == 1


def test_corrupt_byte_requires_durable_data() -> None:
    loop = SimLoop(8)
    disk = SimDisk(loop, "n")

    async def main() -> None:
        await disk.write("pending", b"x")
        with pytest.raises(FileNotFoundError):
            disk.corrupt_byte("pending")

    drive(loop, main())


def test_delete_removes_durable_and_pending_data() -> None:
    loop = SimLoop(9)
    disk = SimDisk(loop, "n")
    missing = False

    async def main() -> None:
        nonlocal missing
        await disk.write("f", b"one")
        await disk.fsync("f")
        await disk.append("f", b"two")
        await disk.delete("f")
        try:
            await disk.read("f")
        except FileNotFoundError:
            missing = True

    drive(loop, main())
    assert missing
    assert disk.pending_count == 0
    assert disk.durable_paths == ()


def test_missing_files_and_invalid_hooks_are_rejected() -> None:
    loop = SimLoop(10)
    disk = SimDisk(loop, "n")

    async def main() -> None:
        with pytest.raises(FileNotFoundError):
            await disk.read("missing")
        with pytest.raises(FileNotFoundError):
            await disk.fsync("missing")
        with pytest.raises(FileNotFoundError):
            await disk.delete("missing")
        with pytest.raises(TypeError):
            await disk.write("f", "text")  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            await disk.write("f", b"x", offset=-1)

    drive(loop, main())

    with pytest.raises(ValueError, match="crash policy"):
        SimDisk(loop, "n", crash_policy="bogus")
    with pytest.raises(ValueError, match="non-negative"):
        disk.stall(-1)
    with pytest.raises(ValueError, match="non-negative"):
        disk.fail_writes(-1)
