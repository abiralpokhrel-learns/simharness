"""CLI coverage for record, taped runs, plan injection and reports."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from simharness.cli import main
from simharness.faults import Fault, save_plan
from simharness.report import load_manifest
from simharness.tape import Tape


def record(tape: Path) -> Tape:
    code = main(
        [
            "record",
            "--out",
            str(tape),
            "--rows",
            "30",
            "--batch-size",
            "10",
            "--jitter-ms",
            "0",
        ]
    )
    assert code == 0
    return Tape.load(tape)


def duplicate_plan(path: Path) -> Path:
    save_plan(
        path,
        [
            Fault(
                0,
                "duplicate_messages",
                {"src": "broker", "dst": "consumer", "count": 2},
            )
        ],
    )
    return path


def test_record_command_writes_a_replayable_tape(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    tape_path = tmp_path / "tape.jsonl"
    tape = record(tape_path)
    assert len(tape.deliveries) == 3
    captured = capsys.readouterr().out
    assert "record: 3 delivery(s)" in captured
    assert "simharness run taped_consumer --tape" in captured

    out = tmp_path / "out"
    assert (
        main(
            [
                "run",
                "taped_consumer",
                "--tape",
                str(tape_path),
                "--seeds",
                "0:2",
                "--out",
                str(out),
            ]
        )
        == 0
    )
    results = (out / "results.jsonl").read_text(encoding="utf-8").splitlines()
    assert [json.loads(line)["seed"] for line in results] == [0, 1]
    manifest = load_manifest(out)
    assert manifest is not None
    assert manifest.tape == tape_path.as_posix()


def test_plan_driven_taped_run_and_exact_replay(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    tape_path = tmp_path / "tape.jsonl"
    record(tape_path)
    plan_path = duplicate_plan(tmp_path / "plan.json")

    correct = tmp_path / "correct"
    assert (
        main(
            [
                "run",
                "taped_consumer",
                "--tape",
                str(tape_path),
                "--seeds",
                "0:1",
                "--plan",
                str(plan_path),
                "--out",
                str(correct),
            ]
        )
        == 0
    )

    failing = tmp_path / "failing"
    assert (
        main(
            [
                "run",
                "taped_consumer",
                "--bug",
                "non_idempotent_write",
                "--tape",
                str(tape_path),
                "--seeds",
                "0:1",
                "--plan",
                str(plan_path),
                "--out",
                str(failing),
            ]
        )
        == 1
    )
    payload = json.loads((failing / "results.jsonl").read_text(encoding="utf-8"))
    assert "no_duplicates" in {item["invariant"] for item in payload["violations"]}

    capsys.readouterr()
    replay = [
        "replay",
        "taped_consumer",
        "--bug",
        "non_idempotent_write",
        "--tape",
        str(tape_path),
        "--seed",
        "0",
        "--plan",
        str(failing / "plans" / "0.json"),
        "--expect-hash",
        payload["trace_hash"],
    ]
    assert main(replay) == 1
    assert f"trace_hash={payload['trace_hash']}" in capsys.readouterr().out


def test_taped_scenario_requires_a_tape(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["run", "taped_consumer", "--seeds", "0:1", "--out", str(tmp_path)]) == 2
    assert "requires --tape" in capsys.readouterr().err


def test_report_for_taped_run_replays_the_tape(tmp_path: Path) -> None:
    tape_path = tmp_path / "tape.jsonl"
    record(tape_path)
    plan_path = duplicate_plan(tmp_path / "plan.json")
    out = tmp_path / "failing"
    assert (
        main(
            [
                "run",
                "taped_consumer",
                "--bug",
                "non_idempotent_write",
                "--tape",
                str(tape_path),
                "--seeds",
                "0:1",
                "--plan",
                str(plan_path),
                "--out",
                str(out),
            ]
        )
        == 1
    )
    report_path = tmp_path / "report.html"
    assert main(["report", "--in", str(out), "--out", str(report_path)]) == 0
    document = report_path.read_text(encoding="utf-8")
    assert "--tape" in document
    assert tape_path.as_posix() in document
    assert "simharness replay taped_consumer --bug non_idempotent_write --tape" in document
