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

### Limits

- The tape records **deliveries**, not the full external world. The production
  sink's behavior is not replayed; the sink is a simulated disk. Broker behavior
  is modeled as at-least-once, not copied from Kafka.
- Programs must be refactored to the `ConsumerIO` ports and must be restartable.
  Programs that keep essential state only in memory will fail under kill faults,
  correctly.
- The program and projector must be importable by module path at replay time.
- Kafka has a **shadow** adapter ([KAFKA.md](KAFKA.md)): it records real client
  interactions but does not replay broker semantics yet. No Postgres adapter ships. The
  bundled `LiveConsumerIO` is a local demonstration.
- Payloads are base64 JSONL. A full production day at volume needs segmenting,
  compression and retention policy; that work is not done.
- The recorder SDK is Python. The tape format is language-neutral JSONL, but
  adapters for Rust/Go pipelines would need a small cross-language writer.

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
