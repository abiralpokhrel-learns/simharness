"""HTML report contents, manifest round-trips and exact replay commands."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

import simharness.report as report_module
from simharness.cli import main
from simharness.faults import load_plan
from simharness.report import (
    RunManifest,
    _event_window,
    generate_report,
    load_manifest,
    read_results,
    save_manifest,
)
from simharness.runner import RunResult, run
from simharness.scenarios import resolve_scenario
from simharness.trace import Event, canonical_json
from simharness.verify import Violation

FAULT = {"at_ns": 10, "kind": "kill_node", "args": {"node": "consumer"}}


def make_result(
    seed: int,
    *,
    violations: tuple[Violation, ...] = (),
    plan: tuple[dict[str, object], ...] = (),
) -> RunResult:
    return RunResult(
        seed=seed,
        plan=[dict(fault) for fault in plan],
        trace_hash="a" * 64,
        events=3,
        stop_reason="idle",
        violations=list(violations),
        final_state_hash="b" * 64,
    )


def write_run(
    directory: Path,
    results: tuple[RunResult, ...],
    manifest: RunManifest | None = None,
) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    lines = [canonical_json(result.to_json()) for result in results]
    (directory / "results.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    if manifest is not None:
        save_manifest(directory, manifest)


def test_manifest_roundtrip_and_rejection(tmp_path: Path) -> None:
    manifest = RunManifest(
        scenario="consumer_sink",
        bug="commit_before_write",
        seeds="0:10",
        command="simharness run consumer_sink --seeds 0:10",
    )
    save_manifest(tmp_path, manifest)
    assert load_manifest(tmp_path) == manifest

    empty = tmp_path / "empty"
    empty.mkdir()
    assert load_manifest(empty) is None

    bad_json = tmp_path / "bad-json"
    bad_json.mkdir()
    (bad_json / "manifest.json").write_text("{", encoding="utf-8")
    with pytest.raises(ValueError, match="invalid manifest JSON"):
        load_manifest(bad_json)

    bad_shape = tmp_path / "bad-shape"
    bad_shape.mkdir()
    (bad_shape / "manifest.json").write_text("[]", encoding="utf-8")
    with pytest.raises(ValueError, match="manifest must be a JSON object"):
        load_manifest(bad_shape)

    bad_scenario = tmp_path / "bad-scenario"
    bad_scenario.mkdir()
    (bad_scenario / "manifest.json").write_text('{"scenario": 1}', encoding="utf-8")
    with pytest.raises(ValueError, match="scenario"):
        load_manifest(bad_scenario)


def test_read_results_skips_blank_lines_and_names_bad_line_numbers(tmp_path: Path) -> None:
    good = make_result(1).to_json()
    (tmp_path / "results.jsonl").write_text(
        "\n" + canonical_json(good) + "\n\n", encoding="utf-8"
    )
    assert read_results(tmp_path) == [make_result(1)]

    bad = dict(good)
    bad["seed"] = "nope"
    (tmp_path / "results.jsonl").write_text(
        canonical_json(good) + "\n" + canonical_json(bad) + "\n", encoding="utf-8"
    )
    with pytest.raises(ValueError, match=r"results.jsonl line 2: .*seed"):
        read_results(tmp_path)


def test_event_window_uses_first_fault_then_tail() -> None:
    events = [
        Event(seq=index, t_ns=index, kind="fault" if index == 50 else "app", node="n",
              detail={})
        for index in range(100)
    ]
    window, label = _event_window(events)
    assert [event.seq for event in window] == list(range(30, 70))
    assert label == "40 events around the first fault"

    near_start = [
        Event(seq=index, t_ns=index, kind="fault" if index == 1 else "app", node="n",
              detail={})
        for index in range(100)
    ]
    window, _ = _event_window(near_start)
    assert [event.seq for event in window] == list(range(0, 40))

    quiet = [
        Event(seq=index, t_ns=index, kind="app", node="n", detail={}) for index in range(100)
    ]
    window, label = _event_window(quiet)
    assert [event.seq for event in window] == list(range(60, 100))
    assert label == "last 40 events"

    assert _event_window([]) == ([], "no trace events recorded")


def test_report_without_manifest_uses_saved_plan_and_fixed_command(tmp_path: Path) -> None:
    violation = Violation("no_loss", "rows missing", {"count": 1})
    result = make_result(7, violations=(violation,), plan=(FAULT,))
    output = tmp_path / "out"
    write_run(output, (result,))

    path = generate_report(output, tmp_path / "report.html")
    document = path.read_text(encoding="utf-8")
    assert "Seeds run: 1" in document
    assert "no_loss on seed 7" in document
    assert "a" * 64 in document
    assert "simharness replay &lt;scenario&gt;" in document
    assert "no trace events recorded" in document
    assert "kill_node" in document

    saved = load_plan(output / "plans" / "7.no_loss.min.json")
    assert [fault.to_json() for fault in saved] == [FAULT]


def test_report_gives_each_invariant_its_own_plan_file(tmp_path: Path) -> None:
    violations = (
        Violation("no_loss", "missing", {"count": 1}),
        Violation("per_key_order", "reordered", {"count": 2}),
    )
    result = make_result(9, violations=violations, plan=(FAULT,))
    output = tmp_path / "out"
    write_run(output, (result,))

    document = generate_report(output, tmp_path / "report.html").read_text(encoding="utf-8")
    assert document.count('class="failure"') == 2
    first = output / "plans" / "9.no_loss.min.json"
    second = output / "plans" / "9.per_key_order.min.json"
    assert first.exists()
    assert second.exists()
    assert first.as_posix() in document
    assert second.as_posix() in document
    assert document.count("simharness replay") == 2


def test_report_has_summary_counts_and_a_no_failure_case(tmp_path: Path) -> None:
    output = tmp_path / "out"
    write_run(output, (make_result(0), make_result(1)))
    document = generate_report(output, tmp_path / "report.html").read_text(encoding="utf-8")
    assert "Seeds run: 2" in document
    assert "No invariant violations." in document
    assert "No failures." in document
    assert "Failing seeds: 0" in document


def test_report_rejects_output_over_one_megabyte(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output = tmp_path / "out"
    write_run(output, (make_result(0),))
    monkeypatch.setattr(report_module, "MAX_REPORT_BYTES", 10)
    with pytest.raises(ValueError, match="1 MB limit"):
        generate_report(output, tmp_path / "report.html")
    assert not (tmp_path / "report.html").exists()


def test_report_sections_replay_exactly(tmp_path: Path) -> None:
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
    document = generate_report(output, tmp_path / "report.html").read_text(encoding="utf-8")
    sections = re.findall(
        r'<section class="failure">.*?<h2>(?P<invariant>[^ ]+) on seed '
        r"(?P<seed>\d+)</h2>.*?Trace hash: <code>(?P<hash>[0-9a-f]+)</code>.*?"
        r"--plan (?P<plan>[^ ]+) --expect-hash (?P<expected>[0-9a-f]+)",
        document,
        re.S,
    )
    assert len(sections) >= 2
    scenario = resolve_scenario("consumer_sink", "commit_before_write")
    for invariant, seed_text, _section_hash, plan_text, expected in sections:
        seed = int(seed_text)
        plan = [fault.to_json() for fault in load_plan(Path(plan_text))]
        replayed = run(scenario, seed, plan=plan)
        assert replayed.trace_hash == expected
        assert any(item.invariant == invariant for item in replayed.violations)
