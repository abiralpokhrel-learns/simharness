"""Static, self-contained HTML report generation."""

from __future__ import annotations

import html
import json
import platform
import re
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from simharness import __version__
from simharness.faults import Fault, save_plan
from simharness.incident import IncidentRow, load_incident
from simharness.runner import RunResult, _execute
from simharness.scenarios import resolve_scenario
from simharness.shrink import ShrinkError, shrink
from simharness.trace import Event, canonical_json
from simharness.verify import Violation

MAX_REPORT_BYTES = 1_000_000
PLAN_DIR = "plans"


@dataclass(frozen=True)
class RunManifest:
    """Metadata written next to ``results.jsonl`` so reports can replay failures."""

    scenario: str
    bug: str | None
    seeds: str
    command: str
    incident: str | None = None
    tape: str | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "scenario": self.scenario,
            "bug": self.bug,
            "seeds": self.seeds,
            "command": self.command,
            "incident": self.incident,
            "tape": self.tape,
        }

    @classmethod
    def from_json(cls, value: object) -> RunManifest:
        if not isinstance(value, dict):
            raise ValueError("manifest must be a JSON object")
        scenario = value.get("scenario")
        bug = value.get("bug")
        seeds = value.get("seeds", "")
        command = value.get("command", "")
        incident = value.get("incident")
        tape = value.get("tape")
        if not isinstance(scenario, str) or not scenario:
            raise ValueError("manifest scenario must be a non-empty str")
        if bug is not None and not isinstance(bug, str):
            raise ValueError("manifest bug must be a str or null")
        if not isinstance(seeds, str) or not isinstance(command, str):
            raise ValueError("manifest seeds and command must be strings")
        if incident is not None and not isinstance(incident, str):
            raise ValueError("manifest incident must be a str or null")
        if tape is not None and not isinstance(tape, str):
            raise ValueError("manifest tape must be a str or null")
        return cls(
            scenario=scenario,
            bug=bug,
            seeds=seeds,
            command=command,
            incident=incident,
            tape=tape,
        )


def save_manifest(directory: str | Path, manifest: RunManifest) -> Path:
    """Write ``manifest.json`` in a run directory."""
    path = Path(directory) / "manifest.json"
    path.write_text(canonical_json(manifest.to_json()) + "\n", encoding="utf-8")
    return path


def load_manifest(directory: str | Path) -> RunManifest | None:
    """Read ``manifest.json`` if present, rejecting malformed metadata."""
    path = Path(directory) / "manifest.json"
    if not path.exists():
        return None
    try:
        decoded = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"invalid manifest JSON: {exc.msg}") from exc
    return RunManifest.from_json(decoded)


def read_results(directory: str | Path) -> list[RunResult]:
    """Read and validate ``results.jsonl`` from a run directory."""
    path = Path(directory) / "results.jsonl"
    if not path.exists():
        raise ValueError(f"missing {path}")
    results: list[RunResult] = []
    for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip():
            continue
        try:
            decoded = json.loads(line)
            results.append(RunResult.from_json(decoded))
        except (json.JSONDecodeError, ValueError) as exc:
            raise ValueError(f"results.jsonl line {line_number}: {exc}") from exc
    return results


def _representatives(results: Sequence[RunResult]) -> list[tuple[str, RunResult, Violation]]:
    seen: dict[str, tuple[RunResult, Violation]] = {}
    for result in sorted(results, key=lambda item: item.seed):
        for violation in result.violations:
            seen.setdefault(violation.invariant, (result, violation))
    return [(name, result, violation) for name, (result, violation) in sorted(seen.items())]


def _minimal_plan_name(seed: int, invariant: str, used: set[str]) -> str:
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", invariant).strip("._-") or "invariant"
    stem = f"{seed}.{slug[:40]}"
    candidate = f"{stem}.min.json"
    counter = 2
    while candidate in used:
        candidate = f"{stem}-{counter}.min.json"
        counter += 1
    return candidate


def _escape(value: object) -> str:
    return html.escape(str(value), quote=True)


def _plan_rows(plan: Sequence[Fault]) -> str:
    if not plan:
        return "<p>No fault events are required to reproduce this failure.</p>"
    rows = [
        (
            f"<tr><td>{fault.at_ns}</td><td>{_escape(fault.kind)}</td>"
            f"<td><code>{_escape(canonical_json(fault.args))}</code></td></tr>"
        )
        for fault in plan
    ]
    return (
        '<table class="plan"><thead><tr><th>at_ns</th><th>kind</th><th>args</th></tr>'
        f"</thead><tbody>{''.join(rows)}</tbody></table>"
    )


def _event_window(events: Sequence[Event]) -> tuple[list[Event], str]:
    if not events:
        return [], "no trace events recorded"
    first_fault = next(
        (index for index, event in enumerate(events) if event.kind == "fault"), None
    )
    center = len(events) - 1 if first_fault is None else first_fault
    start = max(0, center - 20)
    end = min(len(events), start + 40)
    start = max(0, end - 40)
    label = "last 40 events" if first_fault is None else "40 events around the first fault"
    return list(events[start:end]), label


def _event_rows(events: Sequence[Event]) -> str:
    rows = [
        (
            f"<tr><td>{event.seq}</td><td>{event.t_ns}</td><td>{_escape(event.kind)}</td>"
            f"<td>{_escape(event.node)}</td>"
            f"<td><code>{_escape(canonical_json(event.detail)[:500])}</code></td></tr>"
        )
        for event in events
    ]
    return (
        '<table class="events"><thead><tr><th>seq</th><th>t_ns</th><th>kind</th>'
        f"<th>node</th><th>detail</th></tr></thead><tbody>{''.join(rows)}</tbody></table>"
    )


def _replay_command(
    manifest: RunManifest | None,
    seed: int,
    plan_path: Path,
    trace_hash: str,
) -> str:
    scenario = manifest.scenario if manifest is not None else "<scenario>"
    parts = ["simharness", "replay", scenario]
    if manifest is not None and manifest.bug is not None:
        parts.extend(["--bug", manifest.bug])
    if manifest is not None and manifest.incident is not None:
        parts.extend(["--incident", manifest.incident])
    if manifest is not None and manifest.tape is not None:
        parts.extend(["--tape", Path(manifest.tape).as_posix()])
    parts.extend(
        [
            "--seed",
            str(seed),
            "--plan",
            plan_path.as_posix(),
            "--expect-hash",
            trace_hash,
        ]
    )
    return " ".join(parts)


def _incident_rows(manifest: RunManifest | None) -> list[IncidentRow] | None:
    if manifest is None or manifest.incident is None:
        return None
    return load_incident(manifest.incident)


def _minimal_failure(
    manifest: RunManifest | None,
    result: RunResult,
    invariant: str,
) -> tuple[list[Fault], list[Event], str, Violation] | None:
    if manifest is None:
        return None
    try:
        scenario = resolve_scenario(
            manifest.scenario,
            manifest.bug,
            incident=_incident_rows(manifest),
            tape=manifest.tape,
        )
        minimal = shrink(scenario, result.seed, result.plan, invariant)
        world, rerun = _execute(
            scenario,
            result.seed,
            [fault.to_json() for fault in minimal],
        )
    except (ShrinkError, ValueError, TypeError, ImportError, OSError):
        return None
    matching = next(
        (violation for violation in rerun.violations if violation.invariant == invariant),
        None,
    )
    if matching is None:
        return None
    return minimal, list(world.trace.events), rerun.trace_hash, matching


def _failure_section(
    directory: Path,
    manifest: RunManifest | None,
    invariant: str,
    result: RunResult,
    violation: Violation,
    plan_name: str,
) -> str:
    plan = [Fault.from_json(item) for item in result.plan]
    trace_hash = result.trace_hash
    events: list[Event] = []
    shown_violation = violation
    minimal = _minimal_failure(manifest, result, invariant)
    if minimal is not None:
        plan, events, trace_hash, shown_violation = minimal

    plans_dir = directory / PLAN_DIR
    plans_dir.mkdir(parents=True, exist_ok=True)
    plan_path = plans_dir / plan_name
    save_plan(plan_path, plan)

    window, label = _event_window(events)
    replay = _replay_command(manifest, result.seed, plan_path, trace_hash)
    plan_heading = "Minimal fault plan" if minimal is not None else "Fault plan (original)"
    return (
        '<section class="failure">'
        f"<h2>{_escape(invariant)} on seed {result.seed}</h2>"
        f"<p>Trace hash: <code>{_escape(trace_hash)}</code></p>"
        f"<p>Violated invariant: <strong>{_escape(shown_violation.invariant)}</strong>"
        f" — {_escape(shown_violation.message)}</p>"
        f"<pre>{_escape(canonical_json(shown_violation.evidence))}</pre>"
        f"<h3>{plan_heading} ({len(plan)} events)</h3>{_plan_rows(plan)}"
        f"<h3>{_escape(label)}</h3>{_event_rows(window)}"
        f"<h3>Replay</h3><pre>{_escape(replay)}</pre>"
        "</section>"
    )


def _summary(results: Sequence[RunResult]) -> str:
    failing = [result.seed for result in results if result.violations]
    counts = Counter(
        violation.invariant for result in results for violation in result.violations
    )
    count_rows = "".join(
        f"<tr><td>{_escape(name)}</td><td>{count}</td></tr>"
        for name, count in sorted(counts.items())
    )
    table = (
        '<table class="counts"><thead><tr><th>invariant</th><th>count</th></tr></thead>'
        f"<tbody>{count_rows}</tbody></table>"
        if count_rows
        else "<p>No invariant violations.</p>"
    )
    return (
        "<section><h1>Summary</h1>"
        f"<p>Seeds run: {len(results)}</p>"
        f"<p>Failing seeds: {len(failing)}"
        f"{' — ' + _escape(', '.join(str(seed) for seed in failing)) if failing else ''}</p>"
        f"{table}</section>"
    )


CSS = """
:root { color-scheme: light dark; }
body { font-family: system-ui, sans-serif; max-width: 1100px; margin: 2rem auto;
       padding: 0 1rem; color: #111; background: #fff; line-height: 1.4; }
h1, h2, h3 { line-height: 1.2; }
table { border-collapse: collapse; width: 100%; margin: .5rem 0 1rem; }
th, td { border: 1px solid #888; padding: .25rem .4rem; text-align: left;
         vertical-align: top; }
pre, code { font-family: ui-monospace, monospace; }
pre { white-space: pre-wrap; word-break: break-word; background: #8881;
      padding: .5rem; overflow-x: auto; }
.failure { border-top: 2px solid #888; margin-top: 2rem; padding-top: 1rem; }
footer { border-top: 1px solid #888; margin-top: 3rem; padding-top: 1rem; }
@media (prefers-color-scheme: dark) {
  body { color: #ddd; background: #111; }
  a { color: #8cf; }
}
"""


def generate_report(
    input_dir: str | Path,
    output: str | Path,
    *,
    command: str = "",
) -> Path:
    """Render a self-contained HTML report from a run directory."""
    directory = Path(input_dir)
    manifest = load_manifest(directory)
    results = read_results(directory)
    used_names: set[str] = set()
    sections: list[str] = []
    for invariant, result, violation in _representatives(results):
        plan_name = _minimal_plan_name(result.seed, invariant, used_names)
        used_names.add(plan_name)
        sections.append(
            _failure_section(
                directory, manifest, invariant, result, violation, plan_name
            )
        )
    footer_parts = [
        f"<p>simharness {_escape(__version__)}; "
        f"Python {_escape(platform.python_version())}</p>"
    ]
    if manifest is not None and manifest.command:
        footer_parts.append(
            f"<p>Run command: <code>{_escape(manifest.command)}</code></p>"
        )
    if command:
        footer_parts.append(f"<p>Command: <code>{_escape(command)}</code></p>")
    document = (
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">"
        "<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">"
        "<title>simharness report</title>"
        f"<style>{CSS}</style></head><body>"
        f"{_summary(results)}"
        "<section><h1>Failures</h1>"
        f"{''.join(sections) if sections else '<p>No failures.</p>'}</section>"
        "<footer>"
        f"{''.join(footer_parts)}"
        "</footer></body></html>"
    )
    encoded = document.encode("utf-8")
    if len(encoded) > MAX_REPORT_BYTES:
        raise ValueError(f"report is {len(encoded)} bytes, over the 1 MB limit")
    path = Path(output)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(encoded)
    return path
