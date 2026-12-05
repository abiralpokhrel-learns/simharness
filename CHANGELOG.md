# Changelog

All notable changes to simharness, by milestone. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

### Added

- **Kafka broker model** (`simharness.kafka_broker`): replay rebuilds partition logs,
  consumer-group assignment (assign/revoke/lost), committed offsets with Kafka's
  next-offset convention, broker kill/restart and consumer restart from commits from a
  v2 interaction tape. A non-owner is never served a partition; uncommitted records are
  redelivered. ISR is not modelled yet.
- **Differential runner** (`simharness.differential`, `simharness differential`): two
  programs on the same tape, or one program under perturbed clocks (fixed shift plus
  seeded jitter). Divergence reports the first differing projected-state key and names
  the tape's nondeterminism inventory as the suspect — tape completeness is now testable.
- **Restartability enforcement**: `checkpoint()` / `restore()` on `ConsumerIO`
  (simulated disk in replay, atomic files when recording), extended `simharness lint`
  rules (module-level mutable state, direct time/random/socket/file access in program
  code), and `simharness restart-check` kill/restart convergence.
- **Segmented tapes** (`simharness.segments`): manifest plus numbered segments
  (10,000 events or ~64 MB), hash chain continuing across segments, content-addressed
  payload deduplication, zstd/zlib compression recorded in the manifest, and
  `simharness tape gc` retention that refuses to delete anything a saved incident needs.
- **Tape format specification** ([TAPE_SPEC.md](TAPE_SPEC.md)) with golden tapes under
  `tests/golden_tapes/`, precise enough for a second-language writer.
- README hero banner and architecture/determinism diagrams under `assets/`.

### Fixed

- `postgres` extra now installs `psycopg[binary]`; plain `psycopg` could not import
  without a system libpq.
- Runtime guards no longer assume every forbidden API exists on the host platform
  (`time.clock_gettime` is Unix-only), and directory fsync is skipped on Windows,
  where directories cannot be opened that way. Both broke the Windows CI matrix.
- README quick-start and record/replay examples verified end-to-end (hashes, counts,
  and tape sizes corrected); CI report badge is now live, and the project is MIT
  licensed (`LICENSE`).

## 0.1.0

First complete version: deterministic simulation core (M0–M10) plus the recorder line
(R1–R3) plus the R4–R6 work listed under Unreleased above; zero runtime dependencies.

### Added

- **Deterministic runtime**: seeded scheduler, virtual clock (int nanoseconds),
  simulated network and disk, node kill/restart, runtime guards that block real time,
  threads, sockets and the global RNG inside a simulation.
- **Fault injection**: ten-kind catalog (kill, restart, partition, drop, delay,
  duplicate, stall, failed writes, byte corruption, clock skew) generated from the seed
  or written by hand as JSON.
- **Verifier**: seven built-in invariants (`no_loss`, `no_duplicates`, `per_key_order`,
  `checksum_match`, `offset_monotonic`, `schema_respected`, `replica_matches_source`)
  with machine-readable violation evidence, plus custom invariants and drift checks.
- **Trace hashing and replay**: SHA-256 hash chain over the event trace; divergence
  raises `DivergenceError` with the first differing event, never a warning.
- **Shrinker**: ddmin plus argument minimization to a 1-minimal failing fault plan.
- **CLI**: `run`, `replay`, `shrink`, `record`, `kafka-record`, `tape-verify`, `report`,
  `import`, `lint`, with documented exit codes and reproducible replay commands.
- **HTML report**: one self-contained file, light and dark, under 1 MB.
- **Incident import**: validated JSONL rows replayed with original relative timing.
- **Recorder (R1)**: `ConsumerIO` ports, hash-chained v1 delivery tapes, live recording,
  taped replay with fault injection, shrink and report compatibility.
- **Kafka shadow recorder (R2)**: v2 interaction tapes capturing polls, commits,
  rebalance callbacks, produce acks and client errors, with config redaction, a
  nondeterminism inventory, and `tape-verify`.
- **Postgres shadow recorder (R3)**: v2 interaction tapes capturing statements, encoded
  parameters, row counts, result digests (rows never stored in the clear), commits,
  rollbacks and SQLSTATE errors, with DSN redaction and `tape-verify`.
- Reference pipelines: `consumer_sink` (four nodes, planted durability bugs) and
  `taped_consumer` (ported consumer with live adapter and projector).
