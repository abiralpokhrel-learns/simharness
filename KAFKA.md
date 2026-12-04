# Kafka shadow recording

This is the first real adapter and the first step of the recorder roadmap:

1. **Kafka shadow recorder** (this document) — observe a real consumer and prove the
   captured interaction tape is complete.
2. Postgres shadow recorder.
3. Full virtualised replay: broker model, differential runner, perturbed clocks.
4. Restartability enforcement and checkpoint API.
5. Segmentation/dedup/compression, then cross-language tape writers.

Shadow mode does **not** virtualise Kafka and does **not** replay the pipeline yet. It runs a
real `confluent_kafka` consumer and records every interaction so the tape can be audited,
verified, and later replayed.

## What is recorded

The adapter wraps a consumer and writes a **v2 interaction tape**:

| Operation | Recorded data |
| --- | --- |
| `subscribe` | topic list |
| `assign`, `revoke`, `lost` | topic/partition/offset partitions from rebalance callbacks |
| `poll` | every poll, including empty polls: timeout and full record batch |
| `poll_error` | error code, message, fatal flag |
| `commit` | requested offsets, asynchronous flag, committed result |
| `commit_error` | requested offsets and the client error |
| `produce_send` / `produce_ack` | optional producer wrapper: key/value bytes and delivery ack |
| `produce_error` | synchronous producer failure |
| `flush` | remaining message count |
| `close` | end of the observed consumer |

Record bytes are preserved as base64; timestamps, headers, partitions and offsets are
recorded as integers/strings. Client configuration is stored in the header with passwords,
tokens and credentials redacted.

The header also carries an explicit nondeterminism inventory:

```json
["wall_clock","broker_assignment","poll_batch_boundaries","offset_commit_acks",
 "produce_acks","client_errors","rebalance_callbacks"]
```

That inventory is the contract for the later replay work: if replay changes under a
perturbed wall clock, an inventory entry is missing or the capture is incomplete.

## Tape format

v2 tapes use the same hash-chained JSONL wrapper as v1:

```json
{"type":"header","format":"simharness-tape-v2","version":2,"program":"kafka-shadow:orders","projector":null,"meta":{"topic":"orders"},"config":{"bootstrap.servers":"localhost:9092"},"nondeterminism":["wall_clock", "..."],"hash":"..."}
{"type":"event","seq":0,"t_ns":0,"op":"subscribe","data":{"topics":["orders"]},"hash":"..."}
{"type":"end","records":1,"duration_ns":0,"hash":"..."}
```

`Tape.load` verifies the chain, sequence numbers, monotonic timestamps, event shape and
end marker exactly as for v1 delivery tapes.

## CLI

Install the optional client:

```console
python -m pip install -e ".[kafka]"
```

Record a consumer for a bounded number of polls:

```console
simharness kafka-record \
    --brokers localhost:9092 \
    --topic orders \
    --group simharness-shadow \
    --from-beginning \
    --max-polls 100 \
    --timeout-ms 500 \
    --commit-every 10 \
    --out kafka-tape.jsonl
```

Verify the tape is structurally complete and print its digest:

```console
simharness tape-verify kafka-tape.jsonl
```

`kafka-record` is a supervisor loop: it polls, optionally commits, and records. To shadow
an existing pipeline, wrap that pipeline's consumer with `ShadowKafkaConsumer` instead of
using the supervisor.

## Using the wrapper in a pipeline

```python
from simharness.kafka import (
    ConfluentKafkaConsumer,
    ShadowKafkaConsumer,
    kafka_tape_writer,
)

config = {"bootstrap.servers": "localhost:9092", "group.id": "orders"}
writer = kafka_tape_writer("tape.jsonl", program="orders-consumer", config=config)
consumer = ShadowKafkaConsumer(ConfluentKafkaConsumer(config), writer)
try:
    consumer.subscribe(["orders"])
    while running:
        message = consumer.poll(0.5)
        ...
        consumer.commit(asynchronous=False)
finally:
    consumer.close()
    writer.close()
```

The wrapper delegates to the real client; it adds only observation. Producer acks use
`ShadowKafkaProducer` in the same way.

## Verification

`tape-verify` validates:

- the tape is v2, hash-chained, and ends with a `close`;
- every op is a known shadow operation;
- polled offsets never go backwards per topic/partition;
- committed offsets never go backwards per topic/partition;
- produce ack offsets never go backwards;
- subscribe/assign/revoke records have valid shapes;
- a nondeterminism inventory is present.

It prints a deterministic digest over `(op, data)` in order, excluding wall-clock timestamps.
Two recordings with the same logical interaction sequence therefore have the same digest
even on different machines.

The test suite also covers the recorder with a deterministic fake Kafka client, including
every poll result, commit, rebalance callback and producer ack. A real-broker integration
test runs when `SIMHARNESS_KAFKA_BROKERS` is set:

```console
export SIMHARNESS_KAFKA_BROKERS=localhost:9092
python -m pytest tests/test_kafka_integration.py
```

## Limits

- Shadow mode only observes. There is no broker model yet, so partitions, rebalances, ISR
  and consumer-group semantics are captured as data but not replayed.
- No differential runner yet: the real pipeline and a model are not executed side by side.
- The wall-clock perturbation check currently operates at the tape-digest level: recording
  the same interaction script under deliberately different clocks yields the same content
  digest. Full differential replay of the real pipeline and a model is the next step.
- `kafka-record` is a demonstration supervisor, not a general pipeline runner.
- No Postgres adapter yet.
- The tape is unsegmented base64 JSONL; volume work is deliberately deferred.
