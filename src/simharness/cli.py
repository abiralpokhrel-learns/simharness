"""Command-line interface for simharness."""

from __future__ import annotations

import argparse
import multiprocessing
import os
import subprocess
import sys
from collections.abc import Iterator, Sequence
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any

from simharness import __version__
from simharness.faults import Fault, load_plan, save_plan
from simharness.guards import LintError, NondeterminismError, lint_paths
from simharness.incident import load_incident, write_incident
from simharness.report import RunManifest, generate_report, save_manifest
from simharness.runner import RunResult, _execute, run
from simharness.scenarios import resolve_scenario
from simharness.shrink import ShrinkError, shrink
from simharness.trace import DivergenceError, canonical_json


def _positive_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if value <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return value


def _seed_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if value < 0:
        raise argparse.ArgumentTypeError("must be non-negative")
    return value


def _add_gc_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("tape", help="segmented tape directory")
    parser.add_argument(
        "incidents",
        nargs="*",
        metavar="INCIDENT",
        help="incident reference that must remain replayable",
    )
    parser.add_argument(
        "--keep",
        action="append",
        default=[],
        metavar="INCIDENT",
        help="incident reference that must remain replayable (repeatable)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the plan without deleting anything",
    )


def build_parser() -> argparse.ArgumentParser:
    """Build the top-level argument parser."""
    parser = argparse.ArgumentParser(
        prog="simharness",
        description=(
            "Deterministic simulation harness for data pipelines: "
            "record a bad day, replay it exactly, prove the fix."
        ),
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    subparsers = parser.add_subparsers(dest="command", metavar="COMMAND")

    run_parser = subparsers.add_parser("run", help="run seeds and record results")
    run_parser.add_argument("scenario", help="consumer_sink, taped_consumer or module:Class")
    run_parser.add_argument("--seeds", required=True, help="seed range, e.g. 0:1000")
    run_parser.add_argument("--bug", help="bug variant for the scenario")
    run_parser.add_argument("--tape", help="recorded tape for taped_consumer")
    run_parser.add_argument("--plan", help="exact fault plan to apply to every seed")
    run_parser.add_argument("--jobs", type=_positive_int, default=1, help="worker processes")
    run_parser.add_argument("--out", default="out", help="output directory")
    run_parser.add_argument("--json", action="store_true", help="emit result JSON lines")

    replay_parser = subparsers.add_parser("replay", help="replay one seed and verify it")
    replay_parser.add_argument("scenario", help="consumer_sink, taped_consumer or module:Class")
    replay_parser.add_argument("--bug", help="bug variant for the scenario")
    replay_parser.add_argument("--incident", help="incident JSONL used as input data")
    replay_parser.add_argument("--tape", help="recorded tape for taped_consumer")
    replay_parser.add_argument("--seed", type=_seed_int, required=True)
    replay_parser.add_argument("--plan", help="saved fault plan")
    replay_parser.add_argument("--expect-hash", help="expected final trace hash")
    replay_parser.add_argument("--save-trace", help="write the trace as JSONL")

    shrink_parser = subparsers.add_parser("shrink", help="shrink a failing fault plan")
    shrink_parser.add_argument("scenario", help="consumer_sink, taped_consumer or module:Class")
    shrink_parser.add_argument("--bug", help="bug variant for the scenario")
    shrink_parser.add_argument("--tape", help="recorded tape for taped_consumer")
    shrink_parser.add_argument("--seed", type=_seed_int, required=True)
    shrink_parser.add_argument("--invariant", help="target invariant (default: any)")
    shrink_parser.add_argument("--out", default="plan.min.json", help="minimal plan path")

    record_parser = subparsers.add_parser("record", help="record a live run into a tape")
    record_parser.add_argument("--out", default="tape.jsonl", help="tape output path")
    record_parser.add_argument("--rows", type=_positive_int, default=500, help="source rows")
    record_parser.add_argument("--batch-size", type=_positive_int, default=10)
    record_parser.add_argument(
        "--jitter-ms", type=_seed_int, default=2, help="maximum real broker jitter"
    )
    record_parser.add_argument("--bug", help="plant a bug in the recorded program")

    report_parser = subparsers.add_parser("report", help="build a static HTML report")
    report_parser.add_argument("--in", dest="input_dir", required=True, help="run directory")
    report_parser.add_argument("--out", default="report.html", help="HTML output path")

    import_parser = subparsers.add_parser("import", help="import a JSONL incident and run it")
    import_parser.add_argument("incident", help="incident JSONL path")
    import_parser.add_argument("--scenario", default="consumer_sink", help="scenario name")
    import_parser.add_argument("--bug", help="bug variant for the scenario")
    import_parser.add_argument("--seed", type=_seed_int, default=0, help="run seed")
    import_parser.add_argument("--out", default="out", help="output directory")

    kafka_parser = subparsers.add_parser(
        "kafka-record", help="shadow-record a real Kafka consumer into a tape"
    )
    kafka_parser.add_argument("--brokers", required=True, help="bootstrap.servers")
    kafka_parser.add_argument("--topic", required=True, help="topic to consume")
    kafka_parser.add_argument("--group", default="simharness-shadow", help="consumer group")
    kafka_parser.add_argument("--out", default="kafka-tape.jsonl", help="tape output path")
    kafka_parser.add_argument("--max-polls", type=_positive_int, default=100)
    kafka_parser.add_argument("--timeout-ms", type=_positive_int, default=500)
    kafka_parser.add_argument("--commit-every", type=_seed_int, default=10)
    kafka_parser.add_argument(
        "--from-beginning", action="store_true", help="auto.offset.reset=earliest"
    )
    kafka_parser.add_argument(
        "--option",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="extra Kafka client option (repeatable)",
    )

    verify_parser = subparsers.add_parser(
        "tape-verify", help="validate a shadow interaction tape and print its summary"
    )
    verify_parser.add_argument("tape", help="interaction tape path")

    tape_parser = subparsers.add_parser("tape", help="tape maintenance commands")
    tape_subparsers = tape_parser.add_subparsers(dest="tape_command", metavar="COMMAND")
    gc_parser = tape_subparsers.add_parser(
        "gc", help="delete segments that no saved incident needs"
    )
    _add_gc_arguments(gc_parser)
    tape_gc_parser = subparsers.add_parser(
        "tape-gc", help="delete segments that no saved incident needs"
    )
    _add_gc_arguments(tape_gc_parser)

    differential_parser = subparsers.add_parser(
        "differential",
        help="replay a tape with a perturbed clock and report divergence",
    )
    differential_parser.add_argument(
        "--tape", required=True, help="recorded delivery tape path"
    )
    differential_parser.add_argument(
        "--perturb-ms",
        type=int,
        required=True,
        help="shift every delivery time by this many milliseconds",
    )
    differential_parser.add_argument(
        "--seed", type=_seed_int, default=0, help="seed for deterministic jitter"
    )

    lint_parser = subparsers.add_parser(
        "lint", help="flag nondeterministic calls that runtime guards cannot intercept"
    )
    lint_parser.add_argument("paths", nargs="+", metavar="PATH")

    restart_parser = subparsers.add_parser(
        "restart-check",
        help="kill and restart a taped program, then compare final state",
    )
    restart_parser.add_argument("--tape", required=True, help="recorded delivery tape path")
    restart_parser.add_argument(
        "--kill-at", type=_seed_int, required=True, help="delivery index to kill after"
    )
    restart_parser.add_argument(
        "--seed", type=_seed_int, default=0, help="replay seed (default: 0)"
    )
    return parser


def _parse_seeds(text: str) -> list[int]:
    parts = text.split(":")
    try:
        if len(parts) == 1:
            seeds = [int(parts[0])]
            if seeds[0] < 0:
                raise ValueError
            return seeds
        if len(parts) not in (2, 3):
            raise ValueError
        start = int(parts[0])
        stop = int(parts[1])
        step = int(parts[2]) if len(parts) == 3 else 1
        if start < 0 or stop < start or step <= 0:
            raise ValueError
        return list(range(start, stop, step))
    except ValueError as exc:
        raise ValueError(f"invalid --seeds {text!r}; expected start:stop[:step]") from exc


def _run_seed(
    task: tuple[str, str | None, str | None, list[dict[str, Any]] | None, int],
) -> RunResult:
    scenario_spec, bug, tape, plan, seed = task
    return run(resolve_scenario(scenario_spec, bug, tape=tape), seed, plan=plan)


def _iter_results(
    scenario_spec: str,
    bug: str | None,
    tape: str | None,
    plan: list[dict[str, Any]] | None,
    seeds: Sequence[int],
    jobs: int,
) -> Iterator[RunResult]:
    if not seeds:
        return
    if jobs == 1:
        scenario = resolve_scenario(scenario_spec, bug, tape=tape)
        for seed in seeds:
            yield run(scenario, seed, plan=plan)
        return
    tasks = [(scenario_spec, bug, tape, plan, seed) for seed in seeds]
    chunksize = max(1, len(tasks) // (jobs * 4))
    context = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(max_workers=jobs, mp_context=context) as pool:
        yield from pool.map(_run_seed, tasks, chunksize=chunksize)


def _replay_command(
    scenario_spec: str,
    bug: str | None,
    seed: int,
    plan_path: Path,
    trace_hash: str,
    incident: str | None = None,
    tape: str | None = None,
) -> str:
    parts = ["simharness", "replay", scenario_spec]
    if bug is not None:
        parts.extend(["--bug", bug])
    if incident is not None:
        parts.extend(["--incident", incident])
    if tape is not None:
        parts.extend(["--tape", Path(tape).as_posix()])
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


def _cmd_run(args: argparse.Namespace, command: str) -> int:
    seeds = _parse_seeds(args.seeds)
    tape = None if args.tape is None else Path(args.tape).as_posix()
    resolve_scenario(args.scenario, args.bug, tape=tape)
    plan = None if args.plan is None else [fault.to_json() for fault in load_plan(args.plan)]
    output = Path(args.out)
    plans_dir = output / "plans"
    plans_dir.mkdir(parents=True, exist_ok=True)
    save_manifest(
        output,
        RunManifest(
            scenario=args.scenario,
            bug=args.bug,
            seeds=args.seeds,
            command=command,
            tape=tape,
        ),
    )
    results_path = output / "results.jsonl"
    failing = 0
    total = 0
    with results_path.open("w", encoding="utf-8") as results_file:
        for result in _iter_results(
            args.scenario, args.bug, tape, plan, seeds, args.jobs
        ):
            total += 1
            payload = result.to_json()
            results_file.write(canonical_json(payload) + "\n")
            if args.json:
                sys.stdout.write(canonical_json(payload) + "\n")
            if result.violations:
                failing += 1
                plan_path = plans_dir / f"{result.seed}.json"
                save_plan(plan_path, [Fault.from_json(item) for item in result.plan])
                replay = _replay_command(
                    args.scenario,
                    args.bug,
                    result.seed,
                    plan_path,
                    result.trace_hash,
                    tape=tape,
                )
                stream = sys.stderr if args.json else sys.stdout
                stream.write(f"seed {result.seed}: {len(result.violations)} violation(s)\n")
                stream.write(f"replay: {replay}\n")
    if not args.json:
        sys.stdout.write(f"run: {total} seed(s), {failing} failing\n")
    return 1 if failing else 0


def _cmd_replay(args: argparse.Namespace) -> int:
    incident = None if args.incident is None else load_incident(args.incident)
    scenario = resolve_scenario(args.scenario, args.bug, incident=incident, tape=args.tape)
    plan = None if args.plan is None else [fault.to_json() for fault in load_plan(args.plan)]
    world, result = _execute(scenario, args.seed, plan)
    if args.save_trace:
        trace_path = Path(args.save_trace)
        trace_path.parent.mkdir(parents=True, exist_ok=True)
        trace_path.write_text(world.trace.to_jsonl(), encoding="utf-8")
    if args.expect_hash is not None and result.trace_hash != args.expect_hash:
        raise DivergenceError(
            len(world.trace.events),
            None,
            None,
            expected_hash=args.expect_hash,
            actual_hash=result.trace_hash,
        )
    sys.stdout.write(
        f"seed {result.seed}: trace_hash={result.trace_hash} "
        f"events={result.events} violations={len(result.violations)}\n"
    )
    return 1 if result.violations else 0


def _cmd_shrink(args: argparse.Namespace) -> int:
    scenario = resolve_scenario(args.scenario, args.bug, tape=args.tape)
    original = run(scenario, args.seed)
    if args.invariant is None:
        if not original.violations:
            sys.stderr.write(f"simharness: seed {args.seed} has no violations to shrink\n")
            return 1
    elif not any(
        violation.invariant == args.invariant for violation in original.violations
    ):
        sys.stderr.write(
            f"simharness: seed {args.seed} does not violate {args.invariant!r}\n"
        )
        return 1
    try:
        minimal = shrink(scenario, args.seed, original.plan, args.invariant)
    except ShrinkError as exc:
        sys.stderr.write(f"simharness: {exc}\n")
        return 1
    output = Path(args.out)
    output.parent.mkdir(parents=True, exist_ok=True)
    save_plan(output, minimal)
    rerun = run(scenario, args.seed, plan=[fault.to_json() for fault in minimal])
    replay = _replay_command(
        args.scenario,
        args.bug,
        args.seed,
        output,
        rerun.trace_hash,
        tape=args.tape,
    )
    sys.stdout.write(
        f"shrink: {len(original.plan)} -> {len(minimal)} fault(s); "
        f"trace_hash={rerun.trace_hash}\n"
    )
    sys.stdout.write(f"replay: {replay}\n")
    return 0


def _cmd_report(args: argparse.Namespace, command: str) -> int:
    path = generate_report(args.input_dir, args.out, command=command)
    sys.stdout.write(f"report: {path}\n")
    return 0


def _cmd_record(args: argparse.Namespace) -> int:
    from taped_consumer.live import record_demo

    tape = record_demo(
        args.out,
        rows=args.rows,
        batch_size=args.batch_size,
        jitter_ns=args.jitter_ms * 1_000_000,
        bug=args.bug or "correct",
    )
    path = Path(args.out).as_posix()
    sys.stdout.write(
        f"record: {len(tape.deliveries)} delivery(s); "
        f"hash={tape.hash}; tape={path}\n"
    )
    sys.stdout.write(
        f"run: simharness run taped_consumer --tape {path} --seeds 0:10 --out out\n"
    )
    return 0


def _parse_options(values: Sequence[str]) -> dict[str, str]:
    options: dict[str, str] = {}
    for item in values:
        key, separator, value = item.partition("=")
        if not separator or not key or not value:
            raise ValueError(f"invalid --option {item!r}; expected KEY=VALUE")
        options[key] = value
    return options


def _cmd_kafka_record(args: argparse.Namespace) -> int:
    from simharness.kafka import record_kafka_topic

    try:
        tape, records = record_kafka_topic(
            brokers=args.brokers,
            topic=args.topic,
            group=args.group,
            out=args.out,
            max_polls=args.max_polls,
            timeout_ms=args.timeout_ms,
            commit_every=args.commit_every,
            from_beginning=args.from_beginning,
            options=_parse_options(args.option),
        )
    except RuntimeError as exc:
        sys.stderr.write(f"simharness: {exc}\n")
        return 2
    path = Path(args.out).as_posix()
    sys.stdout.write(
        f"kafka-record: {len(tape.events)} event(s), {records} record(s); "
        f"hash={tape.hash}; tape={path}\n"
    )
    sys.stdout.write(f"verify: simharness tape-verify {path}\n")
    return 0


def _cmd_tape_verify(args: argparse.Namespace) -> int:
    from simharness.kafka import verify_shadow_tape
    from simharness.postgres import (
        is_postgres_tape,
        verify_postgres_tape,
    )
    from simharness.tape import Tape

    tape = Tape.load(args.tape)
    if is_postgres_tape(tape):
        postgres_summary = verify_postgres_tape(tape)
        sys.stdout.write(
            f"tape: {postgres_summary.events} event(s), "
            f"{postgres_summary.executes} execute(s), "
            f"{postgres_summary.executemany} executemany(s), "
            f"{postgres_summary.commits} commit(s), "
            f"{postgres_summary.rollbacks} rollback(s), "
            f"{postgres_summary.errors} error(s), "
            f"{postgres_summary.result_digests} result digest(s)\n"
        )
        sys.stdout.write("adapter: postgres\n")
        sys.stdout.write(f"digest: {postgres_summary.digest}\n")
        return 0

    summary = verify_shadow_tape(tape)
    sys.stdout.write(
        f"tape: {summary.events} event(s), {summary.polls} poll(s), "
        f"{summary.records} record(s), {summary.commits} commit(s), "
        f"{summary.produce_acks} produce ack(s)\n"
    )
    sys.stdout.write(f"partitions: {', '.join(summary.partitions) or '-'}\n")
    sys.stdout.write(f"digest: {summary.digest}\n")
    return 0


def _cmd_tape_gc(args: argparse.Namespace) -> int:
    from simharness.segments import gc_tape

    incidents = [*args.keep, *args.incidents]
    result = gc_tape(args.tape, incidents, dry_run=args.dry_run)
    for line in result.report():
        sys.stdout.write(line + "\n")
    return 0


def _cmd_differential(args: argparse.Namespace) -> int:
    from simharness.differential import DifferentialRunner, resolve_tape_program
    from simharness.tape import Tape

    tape = Tape.load(args.tape)
    program, projector = resolve_tape_program(tape)
    runner = DifferentialRunner(
        tape,
        program,
        program,
        projector=projector,
        seed=args.seed,
    )
    result = runner.shifted(args.perturb_ms * 1_000_000)
    if result.equal:
        sys.stdout.write("equal\n")
        return 0
    if result.first_differing_key is None:
        sys.stdout.write(
            "diverged: trace hash changed "
            f"({result.baseline_trace_hash} != {result.candidate_trace_hash})\n"
        )
    else:
        sys.stdout.write(
            f"diverged: first differing key {result.first_differing_key!r}\n"
        )
    if result.suspect:
        sys.stdout.write(f"suspect: {result.suspect_reason}\n")
    return 1


def _cmd_import(args: argparse.Namespace, command: str) -> int:
    rows = load_incident(args.incident)
    output = Path(args.out)
    output.mkdir(parents=True, exist_ok=True)
    plans_dir = output / "plans"
    plans_dir.mkdir(parents=True, exist_ok=True)
    incident_copy = write_incident(output / "incident.jsonl", rows)
    save_manifest(
        output,
        RunManifest(
            scenario=args.scenario,
            bug=args.bug,
            seeds=str(args.seed),
            command=command,
            incident=incident_copy.as_posix(),
        ),
    )
    scenario = resolve_scenario(args.scenario, args.bug, incident=rows)
    result = run(scenario, args.seed)
    (output / "results.jsonl").write_text(
        canonical_json(result.to_json()) + "\n", encoding="utf-8"
    )
    if result.violations:
        plan_path = plans_dir / f"{result.seed}.json"
        save_plan(plan_path, [Fault.from_json(item) for item in result.plan])
        replay = _replay_command(
            args.scenario,
            args.bug,
            result.seed,
            plan_path,
            result.trace_hash,
            incident=incident_copy.as_posix(),
        )
        sys.stdout.write(f"seed {result.seed}: {len(result.violations)} violation(s)\n")
        sys.stdout.write(f"replay: {replay}\n")
    sys.stdout.write(
        f"import: {len(rows)} row(s), seed {args.seed}, "
        f"{len(result.violations)} violation(s)\n"
    )
    return 1 if result.violations else 0


def _run_lint(paths: Sequence[str]) -> int:
    try:
        findings = lint_paths(paths)
    except LintError as exc:
        sys.stderr.write(f"simharness: {exc}\n")
        return 2
    for finding in findings:
        sys.stderr.write(
            f"{finding.path}:{finding.line}:{finding.column}: "
            f"{finding.message} [{finding.name}]\n"
        )
    return 1 if findings else 0


def _cmd_restart_check(args: argparse.Namespace) -> int:
    from simharness.differential import resolve_tape_program
    from simharness.restart import assert_restartable
    from simharness.tape import Tape

    tape = Tape.load(args.tape)
    program, _projector = resolve_tape_program(tape)
    try:
        assert_restartable(program, tape, kill_at=args.kill_at, seed=args.seed)
    except AssertionError as exc:
        sys.stderr.write(f"simharness: not restartable: {exc}\n")
        return 1
    sys.stdout.write(
        f"restart-check: restartable at delivery {args.kill_at} (seed {args.seed})\n"
    )
    return 0


def _reexec_with_hash_seed(argv: Sequence[str]) -> int | None:
    if os.environ.get("PYTHONHASHSEED") == "0":
        return None
    env = dict(os.environ)
    env["PYTHONHASHSEED"] = "0"
    return subprocess.call(
        [sys.executable, "-m", "simharness.cli", *argv],
        env=env,
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CLI and return its process exit code."""
    args_list = list(sys.argv[1:] if argv is None else argv)
    reexec = _reexec_with_hash_seed(args_list)
    if reexec is not None:
        return reexec
    parser = build_parser()
    args = parser.parse_args(args_list)
    if args.command is None:
        parser.print_help()
        return 2
    command = "simharness " + " ".join(args_list)
    try:
        if args.command == "run":
            return _cmd_run(args, command)
        if args.command == "replay":
            return _cmd_replay(args)
        if args.command == "shrink":
            return _cmd_shrink(args)
        if args.command == "report":
            return _cmd_report(args, command)
        if args.command == "record":
            return _cmd_record(args)
        if args.command == "kafka-record":
            return _cmd_kafka_record(args)
        if args.command == "tape-verify":
            return _cmd_tape_verify(args)
        if args.command == "tape":
            if args.tape_command is None:
                parser.print_help()
                return 2
            if args.tape_command == "gc":
                return _cmd_tape_gc(args)
            return 2
        if args.command == "tape-gc":
            return _cmd_tape_gc(args)
        if args.command == "differential":
            return _cmd_differential(args)
        if args.command == "import":
            return _cmd_import(args, command)
        if args.command == "lint":
            return _run_lint(list(args.paths))
        if args.command == "restart-check":
            return _cmd_restart_check(args)
    except NondeterminismError as exc:
        sys.stderr.write(f"simharness: nondeterminism: {exc}\n")
        return 4
    except DivergenceError as exc:
        sys.stderr.write(f"simharness: replay divergence: {exc}\n")
        return 3
    except (ValueError, TypeError, OSError, ImportError) as exc:
        sys.stderr.write(f"simharness: {exc}\n")
        return 2
    return 2


if __name__ == "__main__":
    sys.exit(main())
