# taped_consumer

A queue-consumer pipeline that runs unchanged in two worlds:

- **production**, through `LiveConsumerIO` (asyncio + the local filesystem), while
  `RecordingIO` records every delivery into a hash-chained tape;
- **replay**, through `TapeIO`, which serves the recorded deliveries on the simulator's
  virtual clock and backs the sink with `SimDisk`.

The program only uses `simharness.ports.ConsumerIO`, so it cannot read real time, open
sockets or write files directly.

## Variants

| Variant | Planted bug |
| --- | --- |
| `correct` | Upsert by `(partition, offset)`, fsync, then commit |
| `commit_before_write` | Commit the cursor before the sink write |
| `non_idempotent_write` | Append rows without deduplicating |
| `no_fsync_sink` | Acknowledge/commit without fsyncing the sink |

## Files

| File | Role |
| --- | --- |
| `program.py` | `TapedConsumer` program, batch codec, `TapedConsumerProjector` |
| `live.py` | `LiveConsumerIO` real-time adapter and `record_demo()` recorder driver |

The projector reconstructs `source`, `sink` and `commits` state so the standard
`no_loss`, `no_duplicates`, `per_key_order`, `checksum_match`, `offset_monotonic` and
`schema_respected` invariants run unchanged.

## Usage

```console
simharness record --out tape.jsonl --rows 200 --batch-size 10 --jitter-ms 2
simharness run taped_consumer --tape tape.jsonl --seeds 0:200 --out out
simharness run taped_consumer --tape tape.jsonl --bug no_fsync_sink --seeds 0:20 --out out-buggy

# Prove the tape is complete and the program survives a kill.
simharness differential --tape tape.jsonl --perturb-ms 5
simharness restart-check --tape tape.jsonl --kill-at 40
```

```python
from taped_consumer import TapedConsumer, TapedConsumerProjector
from simharness.tape import Tape
from simharness.taped import TapeScenario
from simharness.runner import run

scenario = TapeScenario(
    Tape.load("tape.jsonl"),
    TapedConsumer("commit_before_write"),
    TapedConsumerProjector(),
)
result = run(scenario, seed=64, plan=[])
```

See [RECORDER.md](../../RECORDER.md) for the tape format, fault model and limits.
