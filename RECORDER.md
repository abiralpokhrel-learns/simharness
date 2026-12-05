# Record and replay

`simharness` can now record a **real run of a pipeline** and replay that same
pipeline code deterministically in the simulator. This is the FoundationDB-shaped
half of the product: the code that runs in production is the code that runs in
replay; the tape supplies the nondeterministic inputs it received.

This document explains the architecture, the tape format, the fault model, and
the limits. It is the reference for production adapters and pilot work.

## Why ports

A replay can only be exact if the pipeline's only sources of nondeterminism go
through interfaces the harness controls. The pipeline is therefore split in two:

```text
              ┌──────────────────────────────┐
 production   │      pipeline program        │   replay
 ┌──────────┐ │  async run(io: ConsumerIO)   │ ┌──────────────────┐
 │ real     │◀┤  transform + sink + commit   │▶│ tape-backed port │
 │ clients  │ │                              │ │ + simulated disk │
 └──────────┘ └──────────────────────────────┘ └──────────────────┘
        ▲                  ▲                            ▲
        └──── ports ───────┘                            │
                  RecordingIO captures deliveries ──────┘
```

- The **program** sees only `ConsumerIO`: receive batches, commit cursors, and
  read/write/append/fsync sink files. It never touches real time, sockets or
  files directly.
- **Production** supplies a real adapter for those ports. `RecordingIO` wraps it
  and writes every delivery to a tape.
- **Replay** supplies `TapeIO`, which serves recorded deliveries on the virtual
  clock and backs sink files with `SimDisk`. The same program class runs.

## Tape format

A tape is canonical JSONL with a SHA-256 hash chain:

```json
{"type":"header","format":"simharness-tape-v1","version":1,"program":"taped_consumer.program:TapedConsumer","projector":"taped_consumer.program:TapedConsumerProjector","stream":"batches","meta":{"rows":500},"hash":"..."}
{"type":"delivery","seq":0,"t_ns":0,"stream":"batches","payload":"eyJyb3dzIjpbXX0=","hash":"..."}
{"type":"end","records":1,"duration_ns":0,"hash":"..."}
```

- `t_ns` is the delivery time relative to the first recorded receive.
- Payloads are base64 so arbitrary bytes round-trip.
- The hash chain is seeded with `sha256(b"simharness-tape-v1")` and folds the
  header and every record. `Tape.load` rejects truncation, reordering, edits,
  unknown fields, bad sequence numbers, decreasing timestamps, and bad payloads.
- The `program` and `projector` references name the Python classes to re-run and
  to project invariant state.
- An aborted recording never gets an end record, so it can never be mistaken for
  a complete tape.

## Tape storage

A small recording is still one JSONL file. When a recording grows past 10,000
records or 64 MB of payload, the writer converts it to a **segmented tape
directory**:

```text
tape.jsonl/
  manifest.json
  segment-00000.jsonl.zlib
  segment-00001.jsonl.zst
  blobs/<sha256>
```

The manifest records the format version, program, stream, the segment list with
each segment's record count and final hash, the compression choice and the
overall tape hash. Each segment carries a contiguous slice of the same logical
hash chain. `Tape.load` accepts both the old single-file layout and the new
directory, and validates them identically: same hash chain, sequence numbers,
monotonic timestamps and end marker. The byte-level format is
[TAPE_SPEC.md](TAPE_SPEC.md).

- **Thresholds.** `TapeWriter` segments above 10,000 records or 64 MB of payload
  by default; a small tape stays a single file. `segment=True` forces the
  segmented form and `segment=False` keeps one file regardless of size.
- **Dedup.** Identical payload bytes are stored once under their SHA-256 in
  `blobs/`; records carry a `{"$blob":"..."}` reference. `Tape.load` restores the
  full payload, so callers never see the reference.
- **Compression.** zstd when the optional `zstandard` package is installed,
  otherwise zlib, with a per-segment fallback to no compression. The manifest
  records the codec. Install it with `pip install "simharness[zstd]"`.
- **Retention.** `simharness tape gc TAPE --keep INCIDENT` deletes segments that
  no saved incident references. It resolves every incident first and refuses to
  delete anything if a reference is missing, names another tape, or points at a
  segment that is already gone. `--dry-run` prints the plan without deleting.

## Interaction tapes and Kafka shadow

Delivery tapes (v1) feed the ported-consumer replay. Real clients need richer records, so
v2 **interaction tapes** store typed events instead: `subscribe`, `assign`, `revoke`, `lost`,
`poll`, `poll_error`, `commit`, `commit_error`, `produce_send`, `produce_ack`,
`produce_error`, `flush`, `close`. The header carries the client config (secrets redacted)
and an explicit nondeterminism inventory. Both versions share the same hash chain and end
marker; `Tape.load` validates both.

The first real adapter is a Kafka **shadow recorder**: it wraps `confluent_kafka` and
records every client interaction without virtualising the broker. `simharness tape-verify`
checks the recorded poll/commit/ack sequence, monotonic offsets, rebalance records and the
closing event, and prints a deterministic digest. See [KAFKA.md](KAFKA.md). Full virtualised
Kafka replay, broker semantics (partitions, rebalances, ISR) and differential execution are
the next step, not part of the current shadow milestone.

## Recording

```python
from simharness.record import record_program

tape = await record_program(
    program,                 # the ported pipeline
    live_io,                 # real ConsumerIO adapter
    "tape.jsonl",
    program_ref="mypkg.pipeline:Consumer",
    projector_ref="mypkg.pipeline:Projector",
    meta={"rows": 500},
)
```

`RecordingIO` timestamps each successful `receive()` and appends it before
returning it to the program. Commits and disk writes are not recorded: they are
deterministic effects of the program and the recorded inputs, so replay
recomputes them.

The bundled demo adapter (`taped_consumer.live.LiveConsumerIO`) uses asyncio and
the local filesystem. It exists to exercise the path without Kafka or Postgres.
A real adapter implements the same `ConsumerIO` methods over the production
client:

| Port | Production adapter requirement |
| --- | --- |
| `receive()` | Return the next batch, its broker cursor, and a monotonic receive timestamp. |
| `commit(cursor, offsets)` | Commit the cursor and per-partition offsets. |
| `now_ns()` | Monotonic clock (real time while recording). |
| `sleep(ns)` | Real sleep; only used for retries. |
| disk methods | Write the sink durably. The recorder does not capture them. |

## Replay

```console
simharness run taped_consumer --tape tape.jsonl --seeds 0:200 --out out
simharness replay taped_consumer --tape tape.jsonl --seed 64 \
    --plan out/plans/64.json --expect-hash <hash>
simharness shrink taped_consumer --tape tape.jsonl --seed 64 --out plan.min.json
simharness report --in out --out report.html
```

`TapeScenario` adds two simulated nodes: `consumer` (the program) and `broker`
(the delivery source). Deliveries are served on the virtual clock at their
recorded relative times. Sink files live on the consumer's `SimDisk`, so crash
policies, stalls and injected write failures apply normally.

### Fault model

| Fault | Effect on replay |
| --- | --- |
| `drop_messages` | The delivery is retried after 2 ms (at-least-once broker). |
| `delay_messages` | Adds latency to the next deliveries. |
| `duplicate_messages` | Delivers the batch again after 1 ms. |
| `partition` | Blocks broker→consumer deliveries for the partition window. |
| `kill_node` (consumer) | Cancels the program; restart resumes from the last commit and redelivers everything uncommitted. |
| `kill_node` (broker) | Pauses deliveries until the broker restarts. |
| `stall_disk`, `fail_write`, `corrupt_byte` | Apply to the consumer's simulated sink disk. |
| `clock_skew` | Applies to the consumer node's clock. |

Generated fault plans are sized to the tape's duration (`fault_window_ns`), not
the default 60 s run, so faults land during the recorded traffic.

### Guarantees

- The same Python program runs while recording and replaying; only the ports
  differ.
- Replay is a pure function of `(tape, program, bug variant, fault plan, seed)`;
  repeated replays have the same trace hash.
- Tape corruption is detected before a run starts.
- Uncommitted work is redelivered after a restart, so correct idempotent
  programs survive kill/partition/drop faults while the planted bugs do not.
- The standard invariants, shrinker, replay verification, CLI and HTML report
  work unchanged on taped scenarios.

## Restartability

Restartability is enforced, not assumed. Two tools catch a program whose durable
state lives outside `ConsumerIO`:

```console
simharness lint my_pipeline.py
simharness restart-check --tape tape.jsonl --kill-at 3
```

`simharness lint` fails program code that writes `global` state, mutates
module-level containers, calls real time or randomness, opens sockets, or uses
direct file I/O (`open` in a write mode, `pathlib` reads and writes). The rule is
scoped to program code: the harness, adapters and tests are not lint targets.
Reading a sink through the port remains allowed; writing it outside the port is
not.

Not every piece of durable state is a sink file or a broker offset. For that
state the port has a checkpoint pair:

```python
async def checkpoint(self, key: str, value: bytes) -> None: ...
async def restore(self, key: str) -> bytes | None: ...
```

`TapeIO` stores checkpoints on the simulated disk, fsyncs each write, and keeps
them across a consumer restart. `RecordingIO` stores them in a
`<tape>.checkpoints/` directory next to the tape, one atomically written file per
key; `LiveConsumerIO` writes them under its sink directory. A checkpoint write is
a deterministic effect and appears in the trace like a sink write, so replay
reproduces it.

The test helper runs the program once uninterrupted and once with a kill at
delivery `kill_at`, then compares the projected final state:

```python
from simharness.restart import assert_restartable

assert_restartable(TapedConsumer("correct"), tape, kill_at=3, seed=0)
```

A failure names the first differing projected key. Programs that keep essential
state in Python memory fail this check by design; move that state to a sink file
or a checkpoint.

## Differential replay

`DifferentialRunner` executes a program and a model program through
`TapeScenario` on the same tape, with the same explicit fault plan (empty by
default) and seed. It compares the two projected final states key by key and
both trace hashes. A difference is a modelling bug, not a pass:

```python
from simharness.differential import DifferentialRunner

runner = DifferentialRunner(tape, real_program, model_program, projector=projector)
result = runner.compare()
if not result.equal:
    print(result.first_differing_key, result.message)
```

The same runner can perturb the clock. `shifted(delta_ns)` moves every delivery
time by a fixed delta; `jittered(bound_ns)` applies deterministic per-delivery
jitter within a bound, drawn from the runner's seed. A clock-independent program
must produce the same projected final state and trace hash in every case:

```python
shifted = runner.shifted(5_000_000)    # +5 ms on every delivery
jittered = runner.jittered(1_000_000)  # deterministic jitter, same seed
```

Perturbation compares a *clock-independent* trace hash: virtual timestamps and
scheduler bookkeeping are excluded because a clock change may move them.
Deliveries, disk operations, application actions, faults and the stop reason are
still committed. The raw trace hashes remain available on the result as
`baseline_raw_trace_hash` / `candidate_raw_trace_hash`. If the outcome changes,
the result reports the first differing projected key and names the tape's
nondeterminism inventory (`result.suspect`) as the suspect.

The CLI compares the recorded program against itself under a shift, so no model program is needed:

```console
simharness differential --tape tape.jsonl --perturb-ms 5
```

It prints `equal` and exits 0, or prints the first divergence and exits 1.

### Limits

- The tape records **deliveries and interactions**, not the full external world.
  The production sink's behavior is not replayed; the sink is a simulated disk.
  Broker behavior is modelled from the tape (partitions, group assignment,
  committed offsets — see [KAFKA.md](KAFKA.md)), not copied from a live Kafka;
  ISR and leader election are not modelled yet.
- Programs must be refactored to the `ConsumerIO` ports and must be restartable.
  This is enforced: `simharness lint` rejects durable state outside the ports and
  `simharness restart-check` fails a program whose projected state changes after
  a kill/restart. Programs that keep essential state only in memory fail by
  design.
- The program and projector must be importable by module path at replay time.
- Kafka and Postgres have **shadow** adapters ([KAFKA.md](KAFKA.md),
  [POSTGRES.md](POSTGRES.md)): they record real client interactions without
  virtualising the client. Replay is where the semantics live — the Kafka broker
  model rebuilds partitions, assignment and commits from the tape; there is no
  Postgres model yet, so transactions and locks are not replayed. The bundled
  `LiveConsumerIO` is a local demonstration.
- Small tapes are base64 JSONL; large tapes segment, deduplicate and compress
  payloads automatically. Retention is manual via `tape gc`; there is no
  automatic age/size policy yet.
- The recorder SDK is Python. The tape format is language-neutral
  ([TAPE_SPEC.md](TAPE_SPEC.md)), but adapters for Rust/Go pipelines still need a
  cross-language writer. Do not write one until a pilot stack needs it.

## Demo

```console
# Record a real-time run of the reference consumer into a tape.
simharness record --out tape.jsonl --rows 30 --batch-size 10 --jitter-ms 1

# Replay the same code, generating faults sized to the tape.
simharness run taped_consumer --tape tape.jsonl --bug no_fsync_sink --seeds 0:20 --out out

# Shrink a failure and replay it exactly.
simharness shrink taped_consumer --bug no_fsync_sink --tape tape.jsonl \
    --seed <seed> --out plan.min.json
```

The replay command printed by `shrink` and `report` includes `--tape`, so the
recorded run is reproducible from the command line alone.
