"""CLI command tests."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import simharness.cli as cli
from simharness import __version__
from simharness.cli import main
from simharness.faults import load_plan
from simharness.guards import NondeterminismError


def test_version_flag_prints_version_and_exits_zero(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exit_info:
        main(["--version"])
    assert exit_info.value.code == 0
    assert __version__ in capsys.readouterr().out


def test_no_command_is_a_usage_error(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([]) == 2
    assert "usage: simharness" in capsys.readouterr().out


def test_run_writes_results_and_plans(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    output = tmp_path / "out"
    code = main(
        [
            "run",
            "consumer_sink",
            "--bug",
            "commit_before_write",
            "--seeds",
            "64:65",
            "--out",
            str(output),
        ]
    )
    assert code == 1
    lines = (output / "results.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    payload = json.loads(lines[0])
    assert payload["seed"] == 64
    assert payload["violations"]
    plan = load_plan(output / "plans" / "64.json")
    assert [fault.to_json() for fault in plan] == payload["plan"]
    captured = capsys.readouterr()
    assert "seed 64: " in captured.out
    assert "replay: simharness replay consumer_sink --bug commit_before_write" in captured.out
    assert "--plan" in captured.out
    assert (output / "manifest.json").exists()


def test_run_json_emits_only_result_lines(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = main(
        [
            "run",
            "consumer_sink",
            "--seeds",
            "0:2",
            "--out",
            str(tmp_path / "out"),
            "--json",
        ]
    )
    assert code == 0
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 2
    payloads = [json.loads(line) for line in lines]
    assert [payload["seed"] for payload in payloads] == [0, 1]
    assert all(payload["violations"] == [] for payload in payloads)


def test_run_jobs_preserves_order_and_results(tmp_path: Path) -> None:
    sequential = tmp_path / "sequential"
    parallel = tmp_path / "parallel"
    assert main(["run", "consumer_sink", "--seeds", "0:3", "--out", str(sequential)]) == 0
    assert (
        main(
            [
                "run",
                "consumer_sink",
                "--seeds",
                "0:3",
                "--out",
                str(parallel),
                "--jobs",
                "2",
            ]
        )
        == 0
    )
    assert (sequential / "results.jsonl").read_text(
        encoding="utf-8"
    ) == (parallel / "results.jsonl").read_text(encoding="utf-8")


def test_run_rejects_bad_seeds(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["run", "consumer_sink", "--seeds", "nope", "--out", str(tmp_path)]) == 2
    assert "invalid --seeds" in capsys.readouterr().err


def test_run_maps_nondeterminism_to_exit_four(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def explode(scenario: object, seed: int, **kwargs: object) -> None:
        del scenario, seed, kwargs
        raise NondeterminismError("time.time", "fixture.py:1")

    monkeypatch.setattr(cli, "run", explode)
    code = main(["run", "consumer_sink", "--seeds", "0:1", "--out", str(tmp_path / "out")])
    assert code == 4


def test_main_reexecs_with_hash_seed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PYTHONHASHSEED")
    calls: list[tuple[list[str], dict[str, str]]] = []

    def fake_call(command: list[str], env: dict[str, str]) -> int:
        calls.append((command, env))
        return 7

    monkeypatch.setattr("subprocess.call", fake_call)
    assert main(["run", "consumer_sink", "--seeds", "0:1"]) == 7
    assert calls[0][1]["PYTHONHASHSEED"] == "0"


def test_replay_verifies_saved_plan_and_saves_trace(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    output = tmp_path / "out"
    assert (
        main(
            [
                "run",
                "consumer_sink",
                "--bug",
                "commit_before_write",
                "--seeds",
                "64:65",
                "--out",
                str(output),
            ]
        )
        == 1
    )
    payload = json.loads((output / "results.jsonl").read_text(encoding="utf-8"))
    trace_path = tmp_path / "trace.jsonl"
    code = main(
        [
            "replay",
            "consumer_sink",
            "--bug",
            "commit_before_write",
            "--seed",
            "64",
            "--plan",
            str(output / "plans" / "64.json"),
            "--expect-hash",
            payload["trace_hash"],
            "--save-trace",
            str(trace_path),
        ]
    )
    assert code == 1
    assert trace_path.exists()
    assert "trace_hash=" in capsys.readouterr().out


def test_replay_hash_mismatch_is_exit_three(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    output = tmp_path / "out"
    main(
        [
            "run",
            "consumer_sink",
            "--bug",
            "commit_before_write",
            "--seeds",
            "64:65",
            "--out",
            str(output),
        ]
    )
    code = main(
        [
            "replay",
            "consumer_sink",
            "--bug",
            "commit_before_write",
            "--seed",
            "64",
            "--plan",
            str(output / "plans" / "64.json"),
            "--expect-hash",
            "0" * 64,
        ]
    )
    assert code == 3
    assert "replay divergence" in capsys.readouterr().err


def test_shrink_writes_a_small_plan(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "plan.min.json"
    code = main(
        [
            "shrink",
            "consumer_sink",
            "--bug",
            "commit_before_write",
            "--seed",
            "64",
            "--invariant",
            "no_loss",
            "--out",
            str(path),
        ]
    )
    assert code == 0
    plan = load_plan(path)
    assert len(plan) <= 4
    captured = capsys.readouterr().out
    assert "shrink:" in captured
    assert "replay: simharness replay consumer_sink --bug commit_before_write" in captured
    assert "trace_hash=" in captured
    assert f"--plan {path.as_posix()} --expect-hash " in captured


def test_shrink_without_a_failure_is_exit_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = main(
        [
            "shrink",
            "consumer_sink",
            "--seed",
            "0",
            "--invariant",
            "no_loss",
            "--out",
            str(tmp_path / "plan.min.json"),
        ]
    )
    assert code == 1
    assert "does not violate" in capsys.readouterr().err


def test_report_is_self_contained_and_has_replay(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    output = tmp_path / "out"
    assert (
        main(
            [
                "run",
                "consumer_sink",
                "--bug",
                "commit_before_write",
                "--seeds",
                "64:65",
                "--out",
                str(output),
            ]
        )
        == 1
    )
    report = tmp_path / "report.html"
    assert main(["report", "--in", str(output), "--out", str(report)]) == 0
    document = report.read_text(encoding="utf-8")
    assert len(document.encode("utf-8")) <= 1_000_000
    assert "Summary" in document
    assert "seed 64" in document
    assert "no_loss" in document
    assert "simharness replay consumer_sink --bug commit_before_write" in document
    assert "prefers-color-scheme: dark" in document
    assert "<script src" not in document
    assert "http://" not in document
    assert "https://" not in document
    assert "Python " in document
    assert "Run command: <code>simharness run consumer_sink" in document
    assert "Command: <code>simharness report --in" in document
    assert "report:" in capsys.readouterr().out


def test_report_missing_directory_is_exit_two(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["report", "--in", str(tmp_path / "missing"), "--out", str(tmp_path)]) == 2
    assert "missing" in capsys.readouterr().err
