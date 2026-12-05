# Postgres shadow recording

This is the second real adapter and step 2 of the recorder roadmap:

1. Kafka shadow recorder.
2. **Postgres shadow recorder** (this document) — observe a real `psycopg` connection and
   prove the captured interaction tape is complete.
3. Full virtualised replay: database model, differential runner, perturbed clocks.
4. Restartability enforcement and checkpoint API.
5. Segmentation/dedup/compression (done, `TAPE_SPEC.md`), then cross-language tape writers.

Shadow mode does **not** virtualise Postgres and does **not** replay the pipeline yet. It
runs a real `psycopg` 3 connection and records every interaction so the tape can be
audited, verified, and later replayed.

## What is recorded

The adapter wraps a connection and writes a **v2 interaction tape**:

| Operation | Recorded data |
| --- | --- |
| `connect` | sanitized DSN and client options |
| `execute` | statement text, encoded parameters, row count, result digest |
| `query` | same `execute` event, with the fetched rows reduced to a digest |
| `executemany` | statement text, encoded parameter list, row count |
| `commit` | commit acknowledgement |
| `rollback` | rollback acknowledgement |
| `execute_error` | statement, parameters, operation, SQLSTATE/message |
| `close` | end of the observed connection |

Parameters preserve common JSON values; floats, bytes, dates, decimals and UUIDs use
explicit tagged encodings. Result rows never enter the tape: `query` hashes canonical row
JSON into a SHA-256 `result_digest`. Plain `execute` returns the driver cursor untouched,
so a pipeline can keep streaming rows itself; use `query` when the recorder should digest
the rows too.

The DSN and client configuration are stored with passwords, tokens and credentials
redacted using the same rules as the Kafka adapter. The header also carries the explicit
nondeterminism inventory:

```json
["wall_clock","statement_order","commit_acks","client_errors","result_digests"]
```

## Tape format

Postgres tapes use the v2 hash-chained JSONL wrapper:

```json
{"type":"header","format":"simharness-tape-v2","version":2,"program":"postgres-shadow:orders","projector":null,"meta":{"adapter":"postgres","database":"orders"},"config":{"dsn":"postgresql://alice:<redacted>@db/orders"},"nondeterminism":["wall_clock","statement_order","commit_acks","client_errors","result_digests"],"hash":"..."}
{"type":"event","seq":0,"t_ns":0,"op":"connect","data":{"dsn":"postgresql://alice:<redacted>@db/orders","config":{}},"hash":"..."}
{"type":"event","seq":1,"t_ns":10,"op":"execute","data":{"statement":"SELECT id FROM orders","parameters":null,"row_count":2,"result_digest":"..."},"hash":"..."}
{"type":"end","records":2,"duration_ns":10,"hash":"..."}
```

`Tape.load` verifies the chain, sequence numbers, monotonic timestamps, event shape and
end marker exactly as for v1 delivery tapes.

## Using the wrapper in a pipeline

Install the optional client with `python -m pip install -e ".[postgres]"`.

Wrap an existing connection:

```python
import psycopg
from simharness.postgres import ShadowPostgresClient, postgres_tape_writer

dsn = "postgresql://app:secret@localhost:5432/orders"
writer = postgres_tape_writer("tape.jsonl", program="orders-loader", dsn=dsn)
shadow = ShadowPostgresClient(psycopg.connect(dsn), writer, dsn=dsn)
try:
    shadow.execute("INSERT INTO orders (id) VALUES (%s)", (1,))
    rows = shadow.query("SELECT id FROM orders ORDER BY id")
    shadow.commit()
finally:
    shadow.close()
    writer.close()
```

`connect_postgres(dsn, writer, connect_options=...)` is a convenience that opens the real
connection and records its `connect` event.

## Verification

`simharness tape-verify tape.jsonl` detects the Postgres adapter from the tape header and
validates:

- the tape is v2, hash-chained, starts with `connect`, and ends with `close`;
- every op is a known Postgres shadow operation;
- no statement, commit, rollback or error appears after `close`;
- statements are non-empty, row counts are integers, and result digests are valid SHA-256;
- the nondeterminism inventory contains all five required entries.

It prints a deterministic digest over `(op, data)` in order, excluding wall-clock
timestamps. Two recordings with the same logical interaction sequence therefore have the
same digest even on different machines.

The test suite covers the recorder with a deterministic fake Postgres client, every
recorded operation, credential redaction, and good and corrupted tapes. A real-server
integration test runs when `SIMHARNESS_POSTGRES_DSN` is set:

```console
python -m pip install -e ".[postgres]"
SIMHARNESS_POSTGRES_DSN=postgresql://localhost/postgres \
    python -m pytest tests/test_postgres_integration.py
```

## Limits

- Shadow mode only observes. There is no Postgres model yet, so transactions, locks,
  isolation and server-side state are captured as data but not replayed.
- No differential runner yet: the real pipeline and a model are not executed side by side.
- Plain `execute` records the cursor row count but not a result digest, because the
  pipeline still owns the cursor. `query` is the digesting path.
- `executemany` materialises its parameter sequence so it can be both delegated and
  recorded.
- The tape segments, deduplicates and compresses above the recorder thresholds;
  see [TAPE_SPEC.md](TAPE_SPEC.md).
