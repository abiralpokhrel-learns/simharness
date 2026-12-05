"""AST-based nondeterminism linter tests."""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest

from simharness.cli import main
from simharness.guards import LintError, LintFinding, lint_paths


def write_fixture(tmp_path: Path, source: str, name: str = "fixture.py") -> Path:
    path = tmp_path / name
    path.write_text(textwrap.dedent(source), encoding="utf-8")
    return path


def finding_names(findings: list[LintFinding]) -> list[str]:
    return [finding.name for finding in findings]


def test_from_import_is_flagged_without_a_call(tmp_path: Path) -> None:
    path = write_fixture(tmp_path, "from time import time\n")
    findings = lint_paths([path])

    assert finding_names(findings) == ["time.time"]
    assert findings[0].line == 1


def test_aliased_module_call_is_flagged(tmp_path: Path) -> None:
    path = write_fixture(
        tmp_path,
        """
        import time as t
        t.time()
        """,
    )
    assert finding_names(lint_paths([path])) == ["time.time"]


def test_random_module_calls_are_flagged(tmp_path: Path) -> None:
    path = write_fixture(
        tmp_path,
        """
        import random
        random.randrange(10)
        """,
    )
    assert finding_names(lint_paths([path])) == ["random.randrange"]


def test_datetime_now_utcnow_and_today_are_flagged(tmp_path: Path) -> None:
    path = write_fixture(
        tmp_path,
        """
        import datetime
        datetime.datetime.now()
        datetime.datetime.utcnow()
        datetime.datetime.today()
        """,
    )
    assert finding_names(lint_paths([path])) == [
        "datetime.datetime.now",
        "datetime.datetime.utcnow",
        "datetime.datetime.today",
    ]


def test_from_datetime_import_is_flagged_when_called(tmp_path: Path) -> None:
    path = write_fixture(
        tmp_path,
        """
        from datetime import datetime as dt
        dt.now()
        """,
    )
    assert finding_names(lint_paths([path])) == ["datetime.datetime.now"]


def test_every_module_level_forbidden_name_is_flagged(tmp_path: Path) -> None:
    path = write_fixture(
        tmp_path,
        """
        import os
        import socket
        import subprocess
        import threading
        import uuid
        os.urandom(1)
        socket.socket()
        subprocess.Popen([])
        threading.Thread()
        uuid.uuid1()
        uuid.uuid4()
        """,
    )
    assert set(finding_names(lint_paths([path]))) == {
        "os.urandom",
        "socket.socket",
        "subprocess.Popen",
        "threading.Thread",
        "uuid.uuid1",
        "uuid.uuid4",
    }


def test_open_write_and_append_modes_are_flagged(tmp_path: Path) -> None:
    path = write_fixture(
        tmp_path,
        """
        some_mode = "r"
        open("/tmp/a")
        open("/tmp/a", "r")
        open("/tmp/a", mode="rb")
        open("/tmp/a", "w")
        open("/tmp/a", mode="a")
        open("/tmp/a", "r+")
        open("/tmp/a", mode=some_mode)
        """,
    )
    assert finding_names(lint_paths([path])) == ["builtins.open"] * 4


def test_builtins_open_alias_is_flagged(tmp_path: Path) -> None:
    path = write_fixture(
        tmp_path,
        """
        from builtins import open as op
        op("/tmp/a", "w")
        """,
    )
    assert finding_names(lint_paths([path])) == ["builtins.open"]


def test_clean_file_has_no_findings(tmp_path: Path) -> None:
    path = write_fixture(
        tmp_path,
        """
        import datetime
        import random

        rng = random.Random(0)
        value = rng.random()
        stamp = datetime.datetime(2020, 1, 1)
        with open(__file__, encoding="utf-8") as handle:
            handle.read()
        """,
    )
    assert lint_paths([path]) == []


def test_directory_scan_is_recursive_and_skips_ignored_dirs(tmp_path: Path) -> None:
    package = tmp_path / "package"
    package.mkdir()
    (package / "clean.py").write_text("value = 1\n", encoding="utf-8")
    skipped = package / ".venv"
    skipped.mkdir()
    (skipped / "bad.py").write_text("import time\ntime.time()\n", encoding="utf-8")

    assert lint_paths([package]) == []

    (package / "bad.py").write_text("import time\ntime.time()\n", encoding="utf-8")
    findings = lint_paths([package])
    assert len(findings) == 1
    assert {Path(finding.path).name for finding in findings} == {"bad.py"}


def test_bad_input_is_reported_with_location(tmp_path: Path) -> None:
    broken = write_fixture(tmp_path, "def broken(:\n")
    with pytest.raises(LintError, match="syntax error"):
        lint_paths([broken])
    with pytest.raises(LintError, match="path does not exist"):
        lint_paths([tmp_path / "missing.py"])


def test_lint_cli_exit_codes(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    bad = write_fixture(tmp_path, "from time import time\n", name="bad.py")
    good = write_fixture(tmp_path, "value = 1\n", name="good.py")

    assert main(["lint", str(bad)]) == 1
    captured = capsys.readouterr()
    assert "time.time" in captured.err
    assert captured.out == ""

    assert main(["lint", str(good)]) == 0
    assert capsys.readouterr().err == ""

    assert main(["lint", str(tmp_path / "missing.py")]) == 2
    assert "path does not exist" in capsys.readouterr().err


def test_module_level_mutable_state_mutated_by_the_program_is_flagged(
    tmp_path: Path,
) -> None:
    path = write_fixture(
        tmp_path,
        """
        cache = {}
        rows = []
        counter = 0

        def remember(key, value):
            cache[key] = value
            rows.append(value)

        def read(key):
            return cache.get(key)
        """,
    )
    findings = lint_paths([path])

    assert finding_names(findings) == ["module_state.cache", "module_state.rows"]
    assert [finding.line for finding in findings] == [2, 3]


def test_global_writes_are_flagged(tmp_path: Path) -> None:
    path = write_fixture(
        tmp_path,
        """
        counter = 0

        def bump():
            global counter
            counter += 1
        """,
    )
    findings = lint_paths([path])

    assert finding_names(findings) == ["global.counter"]
    assert findings[0].line == 6
    assert "checkpoint()/restore()" in findings[0].message


def test_read_only_module_state_is_not_flagged(tmp_path: Path) -> None:
    path = write_fixture(
        tmp_path,
        """
        cache = {}
        immutable = (1, 2, 3)

        def read(key):
            return cache.get(key)
        """,
    )
    assert lint_paths([path]) == []


@pytest.mark.parametrize(
    "source",
    [
        """
        from pathlib import Path
        Path("/tmp/a").read_text()
        """,
        """
        import pathlib
        pathlib.Path("/tmp/a").write_text("x")
        """,
        """
        from pathlib import Path
        path = Path("/tmp/a")
        path.read_bytes()
        """,
        """
        from pathlib import Path
        path = Path("/tmp/a")
        path.open("w")
        """,
    ],
)
def test_pathlib_file_io_is_flagged(tmp_path: Path, source: str) -> None:
    path = write_fixture(tmp_path, source)
    findings = lint_paths([path])

    assert len(findings) == 1
    assert findings[0].name.startswith("pathlib.Path.")
    assert "direct file I/O" in findings[0].message


def test_harness_adapters_and_tests_are_not_linted() -> None:
    repository = Path(__file__).resolve().parents[1]
    targets = [
        repository / "src" / "simharness" / "tape.py",
        repository / "examples" / "taped_consumer" / "live.py",
        repository / "tests" / "test_guards.py",
    ]
    for target in targets:
        assert lint_paths([target]) == []
