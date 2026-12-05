# Tape format specification

Precise enough for a second-language writer. Covers v1 delivery tapes, v2
interaction tapes, segmented directories, dedup, compression and the
nondeterminism inventory.

## Canonical JSON and the hash chain

All tape JSON is canonical: keys sorted, separators `,` and `:` with no spaces,
ASCII-only output, one line per record with a trailing newline. The seed is
`GENESIS = SHA-256("simharness-tape-v1")` (32 raw bytes).

The header hash is `SHA-256(GENESIS || canonical_json(header_without_hash))`.
For each data record, `hash = SHA-256(previous_hash || canonical_json(record_without_hash))`,
where `previous_hash` is the raw 32-byte digest of the preceding header or
record; the saved `hash` is that digest in lowercase hex. The `end` record is
not folded into the chain: its `hash` is the current chain value. The tape hash
is therefore the chain after the last data record (the header hash when empty).
The end record must be the last line.

## v1 delivery tape

One JSONL file: header, deliveries, end.

```json
{"type":"header","format":"simharness-tape-v1","version":1,"program":"m:P","projector":"m:J"|null,"stream":"batches","meta":{},"hash":"<hex>"}
{"type":"delivery","seq":0,"t_ns":0,"stream":"batches","payload":"<base64>","hash":"<hex>"}
{"type":"end","records":1,"duration_ns":0,"hash":"<hex>"}
```

`seq` is contiguous from 0. `t_ns` is a non-negative integer and never
decreases. `payload` is canonical base64 (standard alphabet, required padding).
`records` counts data records; `duration_ns` is the last `t_ns`, or 0.

## v2 interaction tape

Same wrapper, typed event body, no `stream` member:

```json
{"type":"header","format":"simharness-tape-v2","version":2,"program":"m:P","projector":"m:J"|null,"meta":{},"config":{},"nondeterminism":["wall_clock"],"hash":"<hex>"}
{"type":"event","seq":0,"t_ns":0,"op":"poll","data":{},"hash":"<hex>"}
```

`op` is non-empty; `data` is an object with string keys and no floats. Sequence,
timestamp and end-record rules match v1. A v2 tape has no deliveries; a v1 tape
has no events.

## Segmented tape directory

A segmented tape is a directory:

```text
manifest.json
segment-00000.jsonl.zlib
segment-00001.jsonl.zst
blobs/<sha256>
```

`manifest.json` is one canonical JSON line. Required members:

```json
{"type":"manifest","format":"simharness-tape-segmented-v1","version":1,
 "tape_format":"simharness-tape-v1"|"simharness-tape-v2","tape_version":1|2,
 "program":"m:P","projector":null,"stream":"batches"|null,"meta":{},
 "header_hash":"<hex>","compression":"zstd"|"zlib"|"none","dedup":true,
 "segments":[...],"records":N,"duration_ns":T,"tape_hash":"<hex>"}
```

A v2 manifest also carries `config` and `nondeterminism`. Reconstruct the
logical header exactly as in the single-file format from these members: v1 adds
`stream`; v2 adds `config` and `nondeterminism` and omits `stream`. The manifest
stores header values, not an encoded header line. Each segment entry is:

```json
{"file":"segment-00000.jsonl.zlib","records":10000,"first_seq":0,"last_seq":9999,
 "first_t_ns":0,"last_t_ns":9999,"final_hash":"<hex>","payload_bytes":1234,
 "uncompressed_bytes":5678,"compressed_bytes":2345,"compression":"zlib"}
```

`records` counts data records. `first_seq`/`last_seq` and `first_t_ns`/
`last_t_ns` are inclusive and `null` for a zero-record segment. `final_hash` is
the saved hash of the segment's last line. The last segment also contains the
end record; it is not counted in `records`. `tape_hash` equals the last
segment's `final_hash` and the chain after the final data record. `segments`
lists at least one segment; an empty tape has one segment with only the end
record.

A segment file is the concatenation of canonical JSON record lines (data
records, plus the end record in the last segment only), compressed as one whole
file. There is no per-segment header. The chain is continuous: the first record
of a segment folds onto the previous segment's `final_hash` (or `header_hash`
for the first segment).

Segments hold at most 10,000 data records or 64 MiB of payload, whichever comes
first. A record larger than the byte limit occupies a segment alone. Writers may
emit smaller segments. The last segment additionally holds the end record, so it
may contain one fewer data record than the limit.

Compression extension is `.zst` (zstd), `.zlib` (zlib) or no suffix (`none`).
A segment's `compression` overrides the manifest default when that segment fell
back to another codec. Decompress the whole file, then split on newlines.

## Payload deduplication

When `dedup` is true, content-addressed blob positions are replaced by
`{"$blob":"<sha256>"}`. The raw bytes are stored once in `blobs/<sha256>`; the
file name must equal the lowercase hex SHA-256 of its contents. Blob positions
are: a member named `payload`, `value`, `key` or `__bytes__` whose value is a
canonical base64 string; the second string of a two-string list (a `[name,
value]` header pair); or any canonical base64 string decoding to at least 16
bytes, excluding members named `hash`.

The reference replaces the base64 string, but the hash chain is computed over
the **logical** record with the base64 string restored. A loader replaces each
`{"$blob":"..."}` object with the base64 encoding of the stored bytes before
validating the chain. `$blob` is reserved in segmented records. `blobs/` may be
absent when `dedup` is false or no reference was emitted.

## Nondeterminism inventory

The v2 header and manifest carry `nondeterminism`: unique non-empty strings
naming the external inputs the tape replaces. Kafka shadows use `wall_clock`,
`broker_assignment`, `poll_batch_boundaries`, `offset_commit_acks`,
`produce_acks`, `client_errors` and `rebalance_callbacks`. Postgres shadows use
`wall_clock`, `statement_order`, `commit_acks`, `client_errors` and
`result_digests`. v1 tapes have none.

## Retention and `tape gc`

`tape gc` may add `{"gc":{"kept":[...],"deleted":[...],"incidents":[...]}}` to
the manifest. A tape with a non-empty `gc.deleted` cannot load as a whole. An
incident reference is a JSON object or JSONL line with `tape` plus `segments`
(a list) or `segment` (one reference). A reference is a segment file name, its
basename, its stem (`segment-00000`), its index, or its `final_hash`. Plain
incident rows with `ts_ns` select segments whose `first_t_ns..last_t_ns` range
overlaps the rows' range. Every reference is resolved before anything is
deleted; an unknown reference, a different tape, or an already-deleted segment
aborts the run. Orphaned blobs are removed only after kept segments' blob
references have been read successfully.

## Validation checklist

A reader rejects: missing/extra header members, unsupported format or version,
bad header hash, blank lines, invalid JSON or base64, floats in `data`,
non-contiguous `seq`, negative or decreasing `t_ns`, unknown record types,
records after `end`, wrong `records`/`duration_ns`, bad per-record hash, missing
or extra segments, wrong segment counts/ranges/final hashes, a missing or
corrupt blob, and a manifest `tape_hash`/`records`/`duration_ns` that disagrees
with the validated records.
