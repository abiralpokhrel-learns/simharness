# simharness

A zero-dependency Python library and CLI that runs data-pipeline logic on a deterministic
simulated runtime. It injects faults, checks data invariants, shrinks failures to a minimal
fault sequence, and replays any run exactly from its seed.

A run is fully determined by `(seed, fault_plan, input_data)`. The same triple always
produces the same trace hash.

## Status

Completed through **M10 (packaging)**: the deterministic loop, guards and linter, simulated
network/disk/nodes, trace replay and golden hashes, the seven built-in invariants, the
`consumer_sink` reference pipeline with its four variants, the ten-fault catalog and plan
generator, the ddmin shrinker, the
`run`/`replay`/`shrink`/`report`/`lint`/`import` commands, the self-contained HTML report,
JSONL incident import, and the installable console script.

## Install

Python 3.11 or newer. Runtime dependencies are the standard library only.

```console
python -m pip install .
simharness --version
```

For development, install the test and lint tools as well:

```console
python -m pip install -e ".[dev]"
```

## Quick start

Find a failing seed, shrink its fault plan, then replay the reduced plan exactly:

```console
simharness run consumer_sink --bug commit_before_write --seeds 64:65 --out out
simharness shrink consumer_sink --bug commit_before_write --seed 64 --out plan.min.json
simharness replay consumer_sink --bug commit_before_write --seed 64 --plan plan.min.json \
    --expect-hash <trace_hash printed by shrink>
```

`shrink` prints the trace hash of the minimal plan and a ready-to-run
`simharness replay ... --expect-hash <hash>` command. A wider sweep such as
`--seeds 0:200` finds several failures with the default fault plan.

Try the correct variant against the same catalogue: it must never violate an invariant.

```console
simharness run consumer_sink --seeds 0:200 --out out-correct
```

## Commands

```console
simharness run <scenario> --seeds START:STOP[:STEP] [--bug NAME] [--jobs N] [--out DIR] [--json]
simharness replay <scenario> --seed N [--bug NAME] [--incident FILE] [--plan plan.json]
                   [--expect-hash H] [--save-trace trace.jsonl]
simharness shrink <scenario> --seed N [--bug NAME] [--invariant NAME] [--out plan.min.json]
simharness report --in DIR --out report.html
simharness import incident.jsonl [--scenario NAME] [--bug NAME] [--seed N] [--out DIR]
simharness lint PATH...
```

`<scenario>` is a built-in name such as `consumer_sink`, or a `module:Class` reference to a
`Scenario` implementation.

`run` writes `DIR/results.jsonl` (one `RunResult` per line), `DIR/manifest.json`, and
`DIR/plans/<seed>.json` for each failing seed. `--jobs N` spreads seeds over `N` worker
processes and still returns results in seed order.

Exit codes: `0` no violations, `1` violations found, `2` usage error, `3` replay
divergence, `4` nondeterminism error.

## Incident import

An incident file is JSONL with one object per line:
`{"partition": int, "offset": int, "key": str, "value": int, "ts_ns": int}`.

```console
simharness import examples/incident.jsonl --scenario consumer_sink --out out
simharness report --in out --out report.html
```

Rows are validated field by field, sorted by `(partition, offset)`, and fed to the
producer with their original relative timing. A malformed line exits with code 2 and names
the line number. `import` copies the validated rows into the run directory and records
them in the manifest, so the report's replay commands reproduce the run exactly. Add
`--bug non_idempotent_write` to see the imported incident fail and replay from the CLI.

## Report

`simharness report --in DIR --out report.html` renders one self-contained HTML file
(under 1 MB, inline CSS, no external requests, light and dark mode). For each distinct
failure it shows the seed, trace hash, violated invariant with evidence, the minimal fault
plan, a window of trace events, and the exact `simharness replay ...` command. The footer
records the simharness version, Python version, and the command lines used.

## Library use

```python
from simharness.runner import run
from simharness.trace import replay
from simharness.verify import NoLossInvariant, drift

result = run(scenario, seed)
print(result.trace_hash, [violation.invariant for violation in result.violations])
```

A `Scenario` supplies `name`, `setup(world)`, `invariants(world)`, and `final_state(world)`.
Users add checks with `verify.that(name, fn)`; `drift(source_rows, replica_rows, key)`
reports missing, extra, and differing rows by primary key. `replay(...)` compares a rerun
event by event and raises `DivergenceError` at the first mismatch.

## Development

```console
python -m pytest
python -m ruff check .
python -m mypy --strict src tests examples
```

CI runs the same checks on Ubuntu, macOS, and Windows with Python 3.11 and 3.12, with
`PYTHONHASHSEED=0`.

## Determinism

Read [DETERMINISM.md](DETERMINISM.md) before changing simulation code. Every behaviour has a
test, and a flaky test is treated as a determinism bug.
