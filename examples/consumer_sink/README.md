# consumer_sink

Reference data pipeline with planted durability bugs. It exercises simharness end to end:
four nodes, network messaging, durable journals, crash/restart, and data invariants.

Nodes:

- `producer` sends 500 rows across four partitions with deterministic virtual jitter. It
  retries until the broker acknowledges each row, then exits.
- `broker` appends rows to a partitioned log and committed offsets to a journal, fsyncs
  before acknowledging, and serves batches of uncommitted rows on request.
- `consumer` fetches batches, transforms `value -> value * 2 + 1`, writes the sink, and
  commits offsets. Requests time out and retry, so network faults are tolerated.
- `sink` keeps an ordered row store durable in a journal, upserting by
  `(partition, offset)` in the correct variant.

The default input is 500 rows with repeated keys across partitions, produced at
deterministic virtual times. `run()` checks six data invariants over the final state:
`no_loss`, `no_duplicates`, `per_key_order`, `checksum_match`, `offset_monotonic`, and
`schema_respected`.

## Variants

| Variant | Planted bug | Expected invariant failure |
| --- | --- | --- |
| `correct` | Upsert, fsync, then commit | None |
| `commit_before_write` | Commit the offset before the sink write | `no_loss` |
| `non_idempotent_write` | Append rows without a key | `no_duplicates` |
| `no_fsync_sink` | Acknowledge the sink without fsync | `no_loss` |

```python
from consumer_sink import ConsumerSinkScenario
from simharness.runner import run

result = run(ConsumerSinkScenario("correct"), seed=42)
assert result.violations == []
```
