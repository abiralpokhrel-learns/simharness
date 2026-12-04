"""JSONL incident import, incident-driven input timing, CLI import and replay."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from consumer_sink import ConsumerSinkScenario
from simharness.cli import main
from simharness.incident import (
    IncidentError,
    IncidentRow,
    load_incident,
    parse_incident,
    write_incident,
)
from simharness.report import RunManifest, generate_report, load_manifest, save_manifest
from simharness.runner import RunResult, _execute
from simharness.trace import canonical_json
from simharness.verify import Violation

ROWS = (
    IncidentRow(partition=0, offset=0, key="a", value=1, ts_ns=10_000_000),
    IncidentRow(partition=0, offset=1, key="a", value=2, ts_ns=11_000_000),
    IncidentRow(partition=1, offset=0, key="b", value=3, ts_ns=12_000_000),
)
SAMPLE = Path(__file__).resolve().parents[1] / "examples" / "incident.jsonl"


def write_raw(path: Path, lines: list[str]) -> Path:
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def write_rows(path: Path, rows: tuple[IncidentRow, ...] = ROWS) -> Path:
    return write_raw(path, [canonical_json(row.to_json()) for row in rows])


def test_parse_incident_sorts_rows_and_preserves_timestamps() -> None:
    shuffled = [ROWS[2], ROWS[0], ROWS[1]]
    text = "\n".join(canonical_json(row.to_json()) for row in shuffled) + "\n"
    parsed = parse_incident(text)
    assert parsed == list(ROWS)
    assert [row.ts_ns for row in parsed] == [10_000_000, 11_000_000, 12_000_000]


def test_load_and_write_incident_roundtrip(tmp_path: Path) -> None:
    path = write_rows(tmp_path / "incident.jsonl")
    loaded = load_incident(path)
    assert loaded == list(ROWS)
    copy = write_incident(tmp_path / "copy.jsonl", tuple(reversed(ROWS)))
    assert load_incident(copy) == list(ROWS)
    assert copy.read_text(encoding="utf-8") == path.read_text(encoding="utf-8")


@pytest.mark.parametrize(
    ("bad_line", "needle"),
    [
        ("{}", "missing field 'partition'"),
        ('{"partition": 0, "offset": 0, "key": 1, "value": 1, "ts_ns": 0}', "key must be a str"),
        (
            '{"partition": true, "offset": 0, "key": "a", "value": 1, "ts_ns": 0}',
            "partition must be an int",
        ),
        (
            '{"partition": 0, "offset": 0, "key": "a", "value": "1", "ts_ns": 0}',
            "value must be an int",
        ),
        (
            '{"partition": 0, "offset": -1, "key": "a", "value": 1, "ts_ns": 0}',
            "offset must be non-negative",
        ),
        (
            '{"partition": 0, "offset": 0, "key": "a", "value": 1, "ts_ns": -1}',
            "ts_ns must be non-negative",
        ),
        (
            '{"partition": 0, "offset": 0, "key": "a", "value": 1, "ts_ns": 0, "x": 1}',
            "unknown field 'x'",
        ),
        ("not json", "invalid JSON"),
        ("[]", "row must be a JSON object"),
        ("", "blank line"),
    ],
)
def test_parse_incident_rejects_bad_lines_with_line_numbers(
    bad_line: str, needle: str
) -> None:
    text = canonical_json(ROWS[0].to_json()) + "\n" + bad_line + "\n"
    with pytest.raises(IncidentError) as info:
        parse_incident(text)
    message = str(info.value)
    assert "incident line 2" in message
    assert needle in message


def test_parse_incident_rejects_duplicate_partition_offsets() -> None:
    text = "\n".join([canonical_json(ROWS[0].to_json())] * 2) + "\n"
    with pytest.raises(IncidentError, match=r"line 2.*duplicate"):
        parse_incident(text)


def test_parse_incident_rejects_an_empty_file() -> None:
    with pytest.raises(IncidentError, match="empty"):
        parse_incident("")


def test_incident_scenario_uses_imported_rows_as_source() -> None:
    scenario = ConsumerSinkScenario(bug="correct", incident=list(ROWS), batch_size=1)
    world, result = _execute(scenario, 0, [])
    state = scenario.final_state(world)
    expected = [
        {"key": row.key, "value": row.value, "partition": row.partition, "offset": row.offset}
        for row in ROWS
    ]
    assert state["source"] == expected
    assert scenario.rows == 3
    assert result.violations == []


def test_incident_scenario_preserves_original_relative_timing() -> None:
    scenario = ConsumerSinkScenario(bug="correct", incident=list(ROWS), batch_size=1)
    world, _ = _execute(scenario, 0, [])
    sends = [
        event
        for event in world.trace.events
        if event.kind == "send" and event.detail.get("src") == "producer"
    ]
    targets = [row.ts_ns - ROWS[0].ts_ns for row in ROWS]
    assert len(sends) >= len(ROWS)
    assert sends[0].t_ns == targets[0]
    for event, target in zip(sends[: len(ROWS)], targets, strict=True):
        assert event.t_ns >= target


def test_import_command_writes_a_replayable_run_directory(tmp_path: Path) -> None:
    incident = write_rows(tmp_path / "incident.jsonl")
    output = tmp_path / "out"
    assert (
        main(["import", str(incident), "--scenario", "consumer_sink", "--out", str(output)])
        == 0
    )
    results = (output / "results.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(results) == 1
    payload = json.loads(results[0])
    assert payload["seed"] == 0
    assert payload["violations"] == []

    manifest = load_manifest(output)
    assert manifest is not None
    assert manifest.scenario == "consumer_sink"
    assert manifest.seeds == "0"
    assert manifest.incident == (output / "incident.jsonl").as_posix()
    assert load_incident(output / "incident.jsonl") == list(ROWS)

    assert (
        main(
            [
                "replay",
                "consumer_sink",
                "--incident",
                str(output / "incident.jsonl"),
                "--seed",
                "0",
                "--expect-hash",
                payload["trace_hash"],
            ]
        )
        == 0
    )


def test_import_bad_line_exits_two_and_names_the_line(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    bad = write_raw(
        tmp_path / "bad.jsonl",
        [canonical_json(ROWS[0].to_json()), '{"partition": 0}'],
    )
    output = tmp_path / "out"
    assert main(["import", str(bad), "--out", str(output)]) == 2
    assert "incident line 2" in capsys.readouterr().err
    assert not (output / "results.jsonl").exists()


def test_import_missing_file_is_exit_two(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["import", str(tmp_path / "missing.jsonl"), "--out", str(tmp_path / "o")]) == 2
    assert "missing.jsonl" in capsys.readouterr().err


def test_report_replays_imported_incidents(tmp_path: Path) -> None:
    output = tmp_path / "out"
    incident = write_rows(tmp_path / "incident.jsonl")
    assert main(["import", str(incident), "--out", str(output)]) == 0

    violation = Violation("no_loss", "rows missing", {"count": 1})
    result = RunResult(
        seed=0,
        plan=[],
        trace_hash="a" * 64,
        events=3,
        stop_reason="idle",
        violations=[violation],
        final_state_hash="b" * 64,
    )
    (output / "results.jsonl").write_text(
        canonical_json(result.to_json()) + "\n", encoding="utf-8"
    )
    manifest = load_manifest(output)
    assert manifest is not None
    save_manifest(
        output,
        RunManifest(
            scenario=manifest.scenario,
            bug=manifest.bug,
            seeds=manifest.seeds,
            command=manifest.command,
            incident=manifest.incident,
        ),
    )

    document = generate_report(output, tmp_path / "report.html").read_text(encoding="utf-8")
    assert "--incident" in document
    assert (output / "incident.jsonl").as_posix() in document


def test_sample_incident_imports_and_replays(tmp_path: Path) -> None:
    output = tmp_path / "correct"
    assert main(["import", str(SAMPLE), "--out", str(output)]) == 0
    payload = json.loads((output / "results.jsonl").read_text(encoding="utf-8"))
    assert payload["violations"] == []
    assert (
        main(
            [
                "replay",
                "consumer_sink",
                "--incident",
                str(output / "incident.jsonl"),
                "--seed",
                "0",
                "--expect-hash",
                payload["trace_hash"],
            ]
        )
        == 0
    )


def test_imported_failure_replays_and_reports(tmp_path: Path) -> None:
    output = tmp_path / "failing"
    assert (
        main(
            [
                "import",
                str(SAMPLE),
                "--bug",
                "non_idempotent_write",
                "--out",
                str(output),
            ]
        )
        == 1
    )
    payload = json.loads((output / "results.jsonl").read_text(encoding="utf-8"))
    assert payload["violations"]
    plan = output / "plans" / "0.json"
    assert plan.exists()
    replay = [
        "replay",
        "consumer_sink",
        "--bug",
        "non_idempotent_write",
        "--incident",
        str(output / "incident.jsonl"),
        "--seed",
        "0",
        "--plan",
        str(plan),
        "--expect-hash",
        payload["trace_hash"],
    ]
    assert main(replay) == 1

    report = tmp_path / "report.html"
    assert main(["report", "--in", str(output), "--out", str(report)]) == 0
    document = report.read_text(encoding="utf-8")
    assert "--incident" in document
    assert "Minimal fault plan" in document
