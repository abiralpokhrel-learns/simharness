# simharness

**Deterministic simulation harness for data pipelines.** Reproduce a pipeline failure from
a seed, shrink it to the faults that matter, and prove the replay is exact — without Kafka,
Postgres, or a real cluster.

simharness runs pipeline logic on a simulated runtime: a virtual clock, a simulated
network and disk, and nodes that can crash and restart. Faults are injected from a saved
plan, and data invariants are checked over the final state. A failing run yields a seed and
a fault plan; the shrinker reduces that plan; replay reruns `(seed, plan, input)` and
compares trace hashes, so divergence can never pass silently.

Python 3.11+. Runtime dependencies: none.

## Contents

- [Why simharness](#why-simharness)
- [Core concepts](#core-concepts)
- [How a run works](#how-a-run-works)
- [Install](#install)
- [Quick start](#quick-start)
- [Record and replay](#record-and-replay)
- [CLI reference](#cli-reference)
- [Exit codes](#exit-codes)
- [Run directory](#run-directory)
- [Incident files](#incident-files)
- [HTML report](#html-report)
- [Reference pipeline](#reference-pipeline-consumer_sink)
- [Built-in invariants](#built-in-invariants)
- [Fault catalog](#fault-catalog)
- [Library usage](#library-usage)
- [Project layout](#project-layout)
- [Determinism rules](#determinism-rules)
- [Troubleshooting](#troubleshooting)
- [Development](#development)
- [Scope and limitations](#scope-and-limitations)
- [Status](#status)

## Why simharness

Pipeline bugs rarely fail every time. A lost row, a duplicate, or a reorder usually needs a
crash at the wrong moment, a retry, or a partition. Those conditions are hard to create on
demand and almost impossible to repeat.

simharness makes them repeatable:

- **Deterministic by construction.** Every run is a pure function of
  `(seed, fault_plan, input_data)`.
- **Faults are data, not luck.** A fault plan is JSON; the same plan always applies at the
  same virtual times.
- **Failures are checkable.** Seven built-in invariants describe correct pipeline output,
  and every violation carries machine-readable evidence.
- **Failures are small.** The shrinker returns a 1-minimal plan: removing any single fault
  makes the failure disappear.
- **Replay is provable.** A trace hash commits to the whole event history; a mismatch is an
  error, not a warning.
- **Real runs become tapes.** A production-side recorder captures every delivery a ported
  pipeline receives; replay runs the same program code against that tape with faults.

## Core concepts

| Concept | Meaning |
| --- | --- |
| **Scenario** | The pipeline under test. It creates nodes and tasks, and reports invariants and final state. |
| **Seed** | The only source of randomness. RNG streams are derived as `random.Random(f"{seed}:{stream}")`. |
| **Fault plan** | A JSON list of `{"at_ns": int, "kind": str, "args": {...}}`, sorted by time. Generated from the seed when not supplied. |
| **Run triple** | `(seed, fault_plan, input_data)` — everything that can affect a run. |
| **Trace** | The ordered event log (`sched`, `send`, `deliver`, `disk_write`, `fault`, `node_kill`, ...). |
| **Trace hash** | A SHA-256 hash chain over the trace. The final digest is the run's identity. |
| **Invariant** | A named check over the final state, returning zero or more `Violation`s with evidence. |
| **Shrink** | ddmin plus argument minimization, producing a 1-minimal failing plan. |
| **Replay** | Rerun the same triple and compare the trace hash (or events) with the expected run. |

## How a run works

1. `run()` derives the RNG streams from the seed and creates a fresh `World`.
2. The scenario's `setup()` adds nodes and spawns their coroutine tasks.
3. The fault injector sleeps to each fault's `at_ns`, logs a `fault` event, and applies it
   (kill, partition, drop, delay, duplicate, disk fault, clock skew).
4. The loop drives tasks in seeded scheduler order on the virtual clock until no tasks or
   timers remain (`idle`), the duration passes (`time_limit`), or the event cap is hit
   (`event_limit`).
5. The scenario reports its final state; invariants run and return `Violation`s with
   evidence.
6. The trace is folded into a hash chain:
   `h0 = sha256(b"simharness-trace-v1")`, `h_i = sha256(h_{i-1} + canonical_json(event))`.
   The final digest is the run's `trace_hash`.

A fault plan is just JSON, for example:

```json
[
  {"at_ns": 2216163633, "kind": "kill_node", "args": {"node": "consumer"}},
  {"at_ns": 2239585900, "kind": "restart_node", "args": {"node": "consumer"}}
]
```

## Install

From a checkout:

```console
python -m pip install .
simharness --version
```

For development (adds pytest, hypothesis, ruff, and mypy):

```console
python -m pip install -e ".[dev]"
```

Kafka shadow recording needs the optional client:

```console
python -m pip install -e ".[kafka]"
```

Installing the project also ships the `consumer_sink` example package, so the built-in
scenario works from any directory.

## Quick start

Run one known-failing seed of the reference pipeline:

```console
$ simharness run consumer_sink --bug commit_before_write --seeds 64:65 --out out
seed 64: 99 violation(s)
replay: simharness replay consumer_sink --bug commit_before_write --seed 64 --plan out/plans/64.json --expect-hash <trace-hash>
run: 1 seed(s), 1 failing
```

The exit code is `1` because violations were found — that is the harness doing its job, not
a crash. The failing seed gets its fault plan saved under `out/plans/64.json`, and the
command to reproduce it is printed.

Shrink that plan to the faults that actually matter:

```console
$ simharness shrink consumer_sink --bug commit_before_write --seed 64 --out plan.min.json
shrink: 7 -> 1 fault(s); trace_hash=<trace-hash>
replay: simharness replay consumer_sink --bug commit_before_write --seed 64 --plan plan.min.json --expect-hash <trace-hash>
```

Replay the minimal plan. The hash must match the one printed by `shrink`:

```console
$ simharness replay consumer_sink --bug commit_before_write --seed 64 --plan plan.min.json --expect-hash <trace-hash>
seed 64: trace_hash=<trace-hash> events=1009 violations=38
```

The exit code is again `1` (the expected failure still reproduces). A hash mismatch would
exit `3` and raise `DivergenceError`.

Build a report you can open in a browser:

```console
$ simharness report --in out --out report.html
report: report.html
```

Sweep more seeds, or check that the correct variant never fails:

```console
simharness run consumer_sink --bug commit_before_write --seeds 0:200 --out out-buggy
simharness run consumer_sink --seeds 0:200 --out out-correct
```

> Exact violation counts and hashes depend on the default fault weights in the current
> version. Replays always print the authoritative values; treat the numbers above as
> illustrative.

## Record and replay

The simulator can also replay a **real** pipeline run. The pipeline is ported to the
`ConsumerIO` interface: receive batches, commit cursors, and use sink files. In production
the ports are backed by real clients and `RecordingIO` captures every delivery into a
hash-chained tape; in the simulator the same program runs against the tape and a simulated
disk.

```console
# Record a real-time run of the bundled reference consumer.
simharness record --out tape.jsonl --rows 200 --batch-size 10 --jitter-ms 2

# Replay the same program code with faults sized to the tape.
simharness run taped_consumer --tape tape.jsonl --seeds 0:200 --out out
simharness run taped_consumer --tape tape.jsonl --bug no_fsync_sink --seeds 0:20 --out out-buggy

# Shrink a recorded failure and replay it exactly.
simharness shrink taped_consumer --tape tape.jsonl --bug no_fsync_sink \
    --seed <seed> --out plan.min.json
simharness replay taped_consumer --tape tape.jsonl --bug no_fsync_sink \
    --seed <seed> --plan plan.min.json --expect-hash <hash from shrink>
```

Faults apply at the port boundary: drops become at-least-once retries, duplicates deliver
again, partitions stall deliveries, and a kill/restart resumes from the last commit and
redelivers uncommitted batches. The recorded deliveries, disk contents, commits, trace hash
and standard invariants all replay. Reports and shrink output include `--tape`, so commands
remain reproducible.

The tape format, port contract, fault mapping, guarantees and limits are documented in
[RECORDER.md](RECORDER.md). The bundled `LiveConsumerIO` is a local demonstration adapter;
the Kafka shadow recorder ([KAFKA.md](KAFKA.md)) is the first real adapter, and Postgres is
the next integration point.

### Kafka shadow recording

The first real adapter records a live Kafka consumer without virtualising it: every poll
result, offset commit, rebalance callback, produce ack and client error goes into a v2
interaction tape, together with the client config (secrets redacted) and an explicit
nondeterminism inventory.

```console
python -m pip install -e ".[kafka]"
simharness kafka-record --brokers localhost:9092 --topic orders --group simharness-shadow \
    --from-beginning --max-polls 100 --out kafka-tape.jsonl
simharness tape-verify kafka-tape.jsonl
```

`tape-verify` checks the interaction sequence for monotonic offsets, valid rebalance
records, a terminating close event and a complete inventory, and prints a deterministic
digest. See [KAFKA.md](KAFKA.md) for the recorded operations, wrapper API, verification and
the remaining replay limits.

## CLI reference

```text
simharness run <scenario> --seeds START:STOP[:STEP] [--bug NAME] [--tape FILE]
                   [--plan PLAN] [--jobs N] [--out DIR] [--json]
simharness replay <scenario> --seed N [--bug NAME] [--incident FILE] [--tape FILE]
                   [--plan PLAN] [--expect-hash HASH] [--save-trace FILE]
simharness shrink <scenario> --seed N [--bug NAME] [--tape FILE] [--invariant NAME]
                   [--out PLAN]
simharness record --out tape.jsonl [--rows N] [--batch-size N] [--jitter-ms N] [--bug NAME]
simharness kafka-record --brokers HOST:PORT --topic NAME [--group NAME] [--out FILE]
                   [--max-polls N] [--timeout-ms N] [--commit-every N] [--from-beginning]
simharness tape-verify FILE
simharness report --in DIR --out report.html
simharness import <incident.jsonl> [--scenario NAME] [--bug NAME] [--seed N] [--out DIR]
simharness lint PATH...
```

`<scenario>` is a built-in name (`consumer_sink` or `taped_consumer`) or a `module:Class`
reference to a class implementing the `Scenario` protocol.

### `run`

Execute one or more seeds and write the results.

```console
simharness run consumer_sink --bug commit_before_write --seeds 0:200 --out out
simharness run consumer_sink --seeds 0:1000:10 --jobs 4 --json
```

| Option | Meaning |
| --- | --- |
| `--seeds` | `START:STOP[:STEP]`. `64:65` runs seed 64 only; the stop bound is exclusive. |
| `--bug` | Scenario variant, e.g. one of the four `consumer_sink` variants. |
| `--tape` | Replay a recorded tape (requires the `taped_consumer` scenario). |
| `--plan` | Apply this exact fault plan to every seed instead of generating one. |
| `--jobs` | Run seeds in that many worker processes (`spawn`); results stay in seed order. Default `1`. |
| `--out` | Output directory. Default `out`. |
| `--json` | Emit one canonical-JSON `RunResult` per line on stdout. Progress and replay hints go to stderr. |

For every failing seed, `run` saves `DIR/plans/<seed>.json` and prints an exact
`simharness replay ... --expect-hash ...` command.

### `replay`

Rerun one seed and verify it.

```console
simharness replay consumer_sink --bug commit_before_write --seed 64 \
    --plan out/plans/64.json --expect-hash <trace-hash>
simharness replay consumer_sink --seed 64 --save-trace trace.jsonl
```

| Option | Meaning |
| --- | --- |
| `--plan` | Use a saved plan exactly. Without it, the plan is regenerated from the seed. |
| `--expect-hash` | Expected final trace hash. A mismatch exits `3`. |
| `--save-trace` | Write the trace as JSONL, one event plus its running hash per line. |
| `--incident` | Use an incident file as the input data (see below). |
| `--tape` | Replay a recorded tape (requires `taped_consumer`). |

`replay` checks the hash after running; the lower-level `simharness.trace.replay()` can also
compare event by event and raise `DivergenceError` at the first differing index.

### `shrink`

Reduce a failing plan while the target invariant keeps failing.

```console
simharness shrink consumer_sink --bug commit_before_write --seed 64 \
    --invariant no_loss --out plan.min.json
```

| Option | Meaning |
| --- | --- |
| `--invariant` | Target one invariant. Default: any violation counts as failure. |
| `--out` | Where to write the minimal plan. Default `plan.min.json`. |
| `--tape` | Shrink a failure from a recorded tape (requires `taped_consumer`). |

The result is 1-minimal: dropping any single fault makes the target disappear. The command
prints the minimal plan's trace hash and a ready-to-run replay command.

### `record`

Record a live run of the bundled reference consumer into a tape:

```console
simharness record --out tape.jsonl --rows 200 --batch-size 10 --jitter-ms 2
simharness record --out bad-day.jsonl --rows 200 --bug commit_before_write
```

The reference adapter uses asyncio and the local filesystem. The recorder SDK
(`simharness.record.record_program`) and tape format are reusable by production adapters;
see [RECORDER.md](RECORDER.md).

### `kafka-record`

Record a real Kafka consumer's interactions into a v2 shadow tape:

```console
simharness kafka-record --brokers localhost:9092 --topic orders \
    --group simharness-shadow --from-beginning --max-polls 100 \
    --out kafka-tape.jsonl
```

This requires the optional `kafka` extra. It is an observation supervisor; to shadow an
existing pipeline, wrap its consumer with `ShadowKafkaConsumer`. See [KAFKA.md](KAFKA.md).

### `tape-verify`

Validate a Kafka interaction tape and print a summary and deterministic digest:

```console
simharness tape-verify kafka-tape.jsonl
```

### `report`

Render a run directory as one static HTML file.

```console
simharness report --in out --out report.html
```

See [HTML report](#html-report) for contents.

### `import`

Load a recorded incident and run it as the pipeline input.

```console
simharness import examples/incident.jsonl --scenario consumer_sink --out out
simharness import examples/incident.jsonl --bug non_idempotent_write --out out-buggy
```

The default scenario is `consumer_sink` and the default seed is `0`; `--bug` selects a
variant and `--seed` changes the run's fault plan. The imported rows become the pipeline
input, and the resulting run directory is identical in shape to a normal `run`.

See [Incident files](#incident-files).

### `lint`

Flag nondeterministic calls that runtime guards cannot intercept, such as a name imported
before the guards were installed:

```console
simharness lint my_pipeline.py
simharness lint src/simharness examples/consumer_sink
```

Lint parses files with `ast` and reports `time.time`, `random.random`, `os.urandom`,
`uuid.uuid4`, `socket.socket`, `threading.Thread`, `subprocess.Popen`, write-mode `open`,
`datetime.now`, and their `from x import y` forms. Exit `1` on findings, `2` on bad paths.
(The test suite deliberately contains such calls to exercise the guards, so linting
`tests/` reports findings by design.)

## Exit codes

| Code | Meaning |
| --- | --- |
| `0` | Success, no invariant violations |
| `1` | Invariant violations found (expected when hunting bugs), or `shrink` found nothing to shrink |
| `2` | Usage error: bad arguments, unknown scenario, malformed incident or plan |
| `3` | Replay divergence: trace hash or events differ from the expected run |
| `4` | Nondeterminism error: forbidden call inside a simulation |

## Run directory

```text
out/
├── manifest.json          # scenario, bug, seed range, command, incident/tape path
├── results.jsonl          # one RunResult per line, seed order
└── plans/
    └── 64.json            # saved fault plan for each failing seed
```

Each `RunResult` contains:

| Field | Meaning |
| --- | --- |
| `seed` | Seed used |
| `plan` | The exact fault plan applied |
| `trace_hash` | Final trace hash (run identity) |
| `events` | Number of trace events |
| `stop_reason` | `idle`, `time_limit`, or `event_limit` (possible livelock) |
| `violations` | Invariant name, message, and evidence for each failure |
| `final_state_hash` | Hash of the scenario's canonical final state |

Results are canonical JSON, so two runs can be diffed byte for byte.

## Incident files

An incident is JSONL: one object per line, with the fields below.

```json
{"partition":0,"offset":0,"key":"k0","ts_ns":0,"value":0}
{"partition":0,"offset":1,"key":"k1","ts_ns":5000000,"value":1}
{"partition":1,"offset":0,"key":"k0","ts_ns":50000000,"value":10}
```

| Field | Type | Rule |
| --- | --- | --- |
| `partition` | int | non-negative |
| `offset` | int | non-negative; unique together with `partition` |
| `key` | str | any string |
| `value` | int | any integer |
| `ts_ns` | int | non-negative virtual nanoseconds |

Rows are validated field by field, sorted by `(partition, offset)`, and fed to the producer
with their **original relative timing** (the first row is time zero). Unknown fields,
missing fields, wrong types, duplicate `(partition, offset)` pairs, and blank lines are
rejected; the error names the line number and exits `2`.

`import` copies the validated rows to `DIR/incident.jsonl` and records that path in
`manifest.json`, so replay commands and report links keep working from the run directory.

A complete sample lives at [examples/incident.jsonl](examples/incident.jsonl).

## HTML report

```console
simharness report --in out --out report.html
```

The report is a single file under 1 MB with inline CSS, no external requests, and light and
dark color schemes. It contains:

- **Summary** — seeds run, failing seeds, violation count per invariant.
- **One section per distinct violated invariant** — representative seed, trace hash of the
  minimal run, violation evidence, the minimal fault plan as a table, a 40-event trace
  window centered on the first fault, and the exact replay command.
- **Footer** — simharness version, Python version, and command lines used.

Report generation shrinks a representative of each failure before rendering, and writes the
minimal plans as `DIR/plans/<seed>.<invariant>.min.json`.

## Reference pipeline: `consumer_sink`

The bundled pipeline exercises the whole harness: four nodes, network messaging, durable
journals, crash/restart, retries, and invariants. See
[examples/consumer_sink/README.md](examples/consumer_sink/README.md) for details.

| Node | Role |
| --- | --- |
| `producer` | Sends 500 rows across four partitions with deterministic virtual jitter; retries until acknowledged. |
| `broker` | Durable partitioned log plus committed offsets; fsyncs before acknowledging. |
| `consumer` | Fetches batches, transforms `value -> value * 2 + 1`, writes the sink, then commits. |
| `sink` | Ordered row store, durable in a journal, upserting by `(partition, offset)`. |

| Variant | Planted bug | Must violate |
| --- | --- | --- |
| `correct` | Upsert, fsync, then commit | Nothing, under every catalog fault |
| `commit_before_write` | Commit the offset before the sink write | `no_loss` |
| `non_idempotent_write` | Append rows without a key, commit after | `no_duplicates` |
| `no_fsync_sink` | Acknowledge the sink without fsync | `no_loss` |

## Built-in invariants

All seven are exported from `simharness.verify`. The reference pipeline enables the first
six by default; `replica_matches_source` is available for drift checks.

| Invariant | Definition |
| --- | --- |
| `no_loss` | Every source row `(partition, offset)` appears in the sink at least once. |
| `no_duplicates` | No source row appears in the sink more than once. |
| `per_key_order` | For each key, sink order equals source order. |
| `checksum_match` | Every sink row's checksum equals the recomputed checksum. |
| `offset_monotonic` | A committed offset never decreases and never commits past a row that is absent from the sink. |
| `schema_respected` | Every sink row has exactly the schema's fields and types. |
| `replica_matches_source` | Drift check by primary key: reports missing, extra, and differing rows. |

Add your own with `verify.that(name, fn)`; `fn(state)` returns a `bool` or a list of
`Violation`s.

## Fault catalog

Plans are generated from this catalog with weighted sampling, or written by hand. Every
generated `kill_node` is followed by a `restart_node` at least 1 ms later.

| Kind | Arguments | Effect |
| --- | --- | --- |
| `kill_node` | `node` | Cancel tasks, drop volatile state, apply the disk crash policy |
| `restart_node` | `node` | Fresh node with the same disk |
| `partition` | `group_a`, `group_b`, `duration_ns` | Block delivery between groups, then heal |
| `drop_messages` | `src`, `dst`, `count` | Drop the next `count` messages |
| `delay_messages` | `src`, `dst`, `extra_ns`, `count` | Add latency to the next `count` messages |
| `duplicate_messages` | `src`, `dst`, `count` | Deliver the next `count` messages twice |
| `stall_disk` | `node`, `duration_ns` | Disk operations sleep in virtual time |
| `fail_write` | `node`, `count` | The next `count` writes raise `IOError` |
| `corrupt_byte` | `node`, `path` | Flip one byte of durable data |
| `clock_skew` | `node`, `offset_ns` | Add an offset to that node's clock |

## Library usage

Run a scenario and replay it exactly:

```python
from consumer_sink import ConsumerSinkScenario
from simharness.runner import run
from simharness.trace import replay

scenario = ConsumerSinkScenario("commit_before_write")
result = run(scenario, seed=64)
print(result.trace_hash, [v.invariant for v in result.violations])

# Raises DivergenceError on any mismatch.
replay(scenario, 64, result.plan, expect_hash=result.trace_hash)
```

`run()` raises `RuntimeError` unless `PYTHONHASHSEED=0`; the CLI re-execs itself with the
variable set, so set it yourself when calling the library directly.

| API | Purpose |
| --- | --- |
| `run(scenario, seed, plan=None, *, duration_ns=60_000_000_000, max_events=200_000)` | Execute and verify one run. |
| `run_many(scenario, seeds, **kw)` | Yield results in ascending seed order. |
| `replay(scenario, seed, plan, *, expect_hash=None, expect_trace=None)` | Rerun and compare hash or events. |
| `verify.that(name, fn)` | Wrap a function as an invariant. |
| `verify.drift(source_rows, replica_rows, key)` | Compare two row sets by primary key. |
| `simharness.faults.generate_plan(seed, catalog, duration_ns)` | Build a deterministic plan. |
| `simharness.report.generate_report(input_dir, output)` | Render the HTML report. |

A custom scenario implements four members:

```python
from simharness.verify import NoLossInvariant


class MyScenario:
    name = "my_pipeline"

    def setup(self, world):
        world.add_node("worker", self.worker)

    async def worker(self, node):
        # Simulated I/O only: node.world.loop, node.world.net, node.disk.
        await node.world.loop.sleep(1_000_000)

    def invariants(self, world):
        return [NoLossInvariant()]  # or verify.that(...)

    def final_state(self, world):
        return {"source": [], "sink": [], "commits": []}
```

Use `module:Class` on the CLI to run it: `simharness run mypkg.scenario:MyScenario`.

The `World` API provides `loop`, `net`, `disk`, `nodes`, `log(kind, **detail)`, `rng(stream)`,
`add_node(name, start)`, `kill(name)`, and `restart(name)`. Simulation code must use these
APIs — real time, threads, sockets, files, and the global `random` module are all blocked by
the runtime guards.

## Project layout

```text
src/simharness/
  loop.py      # SimLoop, Task, Future, Event, Queue, virtual clock
  net.py       # SimNet: latency, partitions, drops, delays, duplicates
  disk.py      # SimDisk: durable + pending writes, crash policies, faults
  world.py     # World, Node, kill/restart, app events
  faults.py    # Fault, catalog, plan generation, injector
  trace.py     # Event, hash chain, JSONL traces, replay, DivergenceError
  guards.py    # sim_guards(), NondeterminismError, AST lint
  verify.py    # Invariant, Violation, seven built-ins, drift
  shrink.py    # ddmin, argument minimization, 1-minimality
  runner.py    # Scenario protocol, run(), run_many(), RunResult
  scenarios.py # built-in name / tape / module:Class resolution
  incident.py  # JSONL incident validation and canonical writing
  tape.py      # versioned, hash-chained recording tapes (v1 deliveries, v2 events)
  ports.py     # ConsumerIO / PipelineProgram port contracts
  record.py    # RecordingIO and record_program recorder SDK
  kafka.py     # Kafka shadow recorder and confluent-kafka adapter
  taped.py     # TapeIO, TapeScenario, tape fault adaptation
  report.py    # self-contained HTML report
  cli.py       # argparse entry point
examples/consumer_sink/   # reference pipeline and variants
examples/taped_consumer/  # ported consumer, live adapter, projector
examples/incident.jsonl   # sample incident input
tests/                    # invariants, determinism, acceptance, record/replay, CLI, report
tests/golden/             # committed seed -> trace hash files
```

## Determinism rules

The full contract is in [DETERMINISM.md](DETERMINISM.md). In short:

1. Randomness comes only from `random.Random(f"{seed}:{stream}")` streams: `sched`, `net`,
   `disk`, `faults`, `app`.
2. Virtual time is an `int` of nanoseconds; no floats in ordering.
3. No real time, threads, processes, sockets, or file writes inside a simulation.
4. Never iterate a `set` or rely on `hash()`/`id()` where order matters.
5. Hashed data is canonical JSON; no floats in traced data.
6. `PYTHONHASHSEED=0` is required; the CLI sets it by re-execing itself.
7. Replay divergence always raises `DivergenceError` with the first differing event index.
8. Every behaviour has a test; a flaky test is treated as a determinism bug.

Runtime guards block forbidden calls, and `simharness lint` catches names bound before the
guards were installed.

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| `RuntimeError: PYTHONHASHSEED must be set to 0` | Calling the library directly. Start Python with `PYTHONHASHSEED=0` or use the CLI. |
| Exit `4`, `nondeterminism: ...` | Simulation code used real time, sockets, threads, or the global RNG. Run `simharness lint` and check the reported call site. |
| Exit `3`, `replay divergence` | Seed, plan, input, or code changed since the hash was recorded. Replay the printed command and compare plans/inputs. |
| `unknown scenario` or import error | The scenario spec must be `consumer_sink` or `module:Class` on the Python path. |
| Incident rejected | The message names the line; check types, missing/extra fields, duplicates, and negative timestamps. |
| Report over 1 MB | Too many distinct failures. Report a smaller seed range or fewer variants. |

## Development

```console
python -m pip install -e ".[dev]"
python -m pytest
python -m ruff check .
python -m mypy --strict src tests examples
```

The suite covers the 1000-seed acceptance run for every variant, ten reruns of every
failure, golden trace hashes for ten seeds, subprocess determinism, shrink 1-minimality,
runtime guards and lint, the CLI exit codes, the report, incident import, and record/replay
tape fidelity.

CI runs these checks on Ubuntu, macOS, and Windows with Python 3.11 and 3.12, with
`PYTHONHASHSEED=0`.

The Kafka adapter has an opt-in real-broker integration test:

```console
python -m pip install -e ".[kafka]"
SIMHARNESS_KAFKA_BROKERS=localhost:9092 python -m pytest tests/test_kafka_integration.py
```

## Scope and limitations

simharness is deliberately small:

- It simulates only code written against its `World`/`SimLoop` APIs, and replays only
  programs ported to `ConsumerIO`. It does not intercept syscalls or run unmodified
  third-party clients.
- A tape records deliveries and timing, not the full external world. Sink behavior is a
  simulated disk and broker behavior is modeled as at-least-once, not copied from Kafka.
- The Kafka adapter is **shadow-only**: it observes and records a real consumer but does not
  replay broker semantics yet.
- No Postgres adapter ships; Kafka shadow recording is the first real adapter.
- There are no cloud, auth, billing, GUI, or ML features.
- Time is virtual; a run never waits in real time.
- One run is single-threaded. `--jobs` uses separate OS processes for parallel seeds.
- The fault catalog is fixed at ten kinds; partitions are between two node groups.
- Reports are single files capped at 1 MB.
- Tape payloads are base64 JSONL; production-volume segmenting and retention are not built.

## Status

v0.1.0, complete through milestone **M10**, plus recorder milestones **R1** and **R2**:
port-based recording, hash-chained tapes, taped replay with fault injection, shrink and
report compatibility, and Kafka shadow recording with an interaction-tape verifier.

| Milestone | Scope |
| --- | --- |
| M0 | Repo skeleton, pyproject, CI matrix, determinism contract |
| M1 | Deterministic loop and virtual clock |
| M2 | Runtime guards and AST lint |
| M3 | Simulated network, disk, and node lifecycle |
| M4 | Trace hashing, replay, golden hashes |
| M5 | Reference pipeline and verifier |
| M6 | Fault injection over 1000 seeds |
| M7 | ddmin shrinker with 1-minimality |
| M8 | CLI and static HTML report |
| M9 | Incident import and drift |
| M10 | Packaging and clean-venv install |
| R1 | Recorder: ports, hash-chained tapes, live recording, tape replay with faults |
| R2 | Kafka shadow recorder: v2 interaction tapes, poll/commit/rebalance/ack capture, tape verifier |
