"""Runtime nondeterminism guard tests."""

from __future__ import annotations

import builtins
import datetime
import os
import random
import socket
import subprocess
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path

import pytest

from simharness.guards import NondeterminismError, lint_paths, sim_guards


def _call_time() -> float:
    return time.time()


def test_every_forbidden_call_raises() -> None:
    calls: list[tuple[str, Callable[[], object]]] = [
        ("time.time", lambda: time.time()),
        ("time.time_ns", lambda: time.time_ns()),
        ("time.monotonic", lambda: time.monotonic()),
        ("time.monotonic_ns", lambda: time.monotonic_ns()),
        ("time.perf_counter", lambda: time.perf_counter()),
        ("time.sleep", lambda: time.sleep(0)),
        ("random.random", lambda: random.random()),
        ("random.randint", lambda: random.randint(0, 1)),
        ("random.choice", lambda: random.choice([1])),
        ("random.shuffle", lambda: random.shuffle([1, 2])),
        ("random.randrange", lambda: random.randrange(2)),
        ("random.uniform", lambda: random.uniform(0, 1)),
        ("random.sample", lambda: random.sample([1, 2], 1)),
        ("random.getrandbits", lambda: random.getrandbits(1)),
        ("os.urandom", lambda: os.urandom(1)),
        ("uuid.uuid1", lambda: uuid.uuid1()),
        ("uuid.uuid4", lambda: uuid.uuid4()),
        ("socket.socket", lambda: socket.socket()),
        ("threading.Thread", lambda: threading.Thread(target=lambda: None)),
        ("subprocess.Popen", lambda: subprocess.Popen(["ignored"])),
        ("datetime.datetime.now", lambda: datetime.datetime.now()),
        ("datetime.datetime.utcnow", lambda: datetime.datetime.utcnow()),
        ("datetime.datetime.today", lambda: datetime.datetime.today()),
    ]

    with sim_guards():
        for expected_name, call in calls:
            with pytest.raises(NondeterminismError) as info:
                call()
            assert info.value.name == expected_name


def test_caller_location_points_at_the_call_site() -> None:
    with sim_guards(), pytest.raises(NondeterminismError) as info:
        _call_time()

    location = info.value.caller_location
    filename, line = location.rsplit(":", 1)
    assert Path(filename).name == Path(__file__).name
    assert line.isdigit()
    assert info.value.name == "time.time"


def test_originals_are_restored_after_an_exception() -> None:
    original_time = time.time
    original_random = random.random
    original_open = builtins.open
    original_datetime = datetime.datetime

    with pytest.raises(RuntimeError, match="boom"), sim_guards():
        assert time.time is not original_time
        assert random.random is not original_random
        assert builtins.open is not original_open
        assert datetime.datetime is not original_datetime
        raise RuntimeError("boom")

    assert time.time is original_time
    assert random.random is original_random
    assert builtins.open is original_open
    assert datetime.datetime is original_datetime


def test_nested_guards_restore_the_outer_guard() -> None:
    original_time = time.time
    with sim_guards():
        with sim_guards(), pytest.raises(NondeterminismError):
            time.time()
        with pytest.raises(NondeterminismError) as info:
            time.time()
        assert info.value.name == "time.time"
    assert time.time is original_time


def test_reading_files_is_allowed(tmp_path: Path) -> None:
    path = tmp_path / "data.txt"
    path.write_text("hello", encoding="utf-8")

    with sim_guards(), open(path, encoding="utf-8") as handle:
        assert handle.read() == "hello"


@pytest.mark.parametrize("mode", ["w", "a", "x", "r+", "wb", "ab"])
def test_write_and_append_modes_are_rejected(tmp_path: Path, mode: str) -> None:
    path = tmp_path / "new.txt"

    with sim_guards(), pytest.raises(NondeterminismError) as info:
        open(path, mode)  # noqa: SIM115

    assert info.value.name == "builtins.open"
    assert not path.exists()


def test_seeded_random_instances_and_datetime_values_are_allowed() -> None:
    with sim_guards():
        first = random.Random(123).random()
        second = random.Random(123).random()
        assert first == second
        assert datetime.datetime(2020, 1, 1).year == 2020


def test_lint_flags_a_global_write(tmp_path: Path) -> None:
    path = tmp_path / "fixture.py"
    path.write_text(
        "counter = 0\n\ndef bump():\n    global counter\n    counter += 1\n",
        encoding="utf-8",
    )

    findings = lint_paths([path])

    assert [finding.name for finding in findings] == ["global.counter"]
    assert findings[0].line == 5
