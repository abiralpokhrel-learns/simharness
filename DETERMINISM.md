# Determinism Contract

Copied from the build specification, section 2. These rules apply to every file in this
repository.

1. All randomness comes from `random.Random` instances derived from the run seed:
   `random.Random(f"{seed}:{stream}")`. Streams: `sched`, `net`, `disk`, `faults`, `app`.
   Never use the global `random` module, `os.urandom`, `uuid4` or `secrets`.
2. Virtual time is an `int` of nanoseconds. No floats in time or ordering logic.
3. Never read real time (`time.*`, `datetime.now`) inside simulation code.
4. No threads, processes, real sockets or real file writes inside a simulation.
5. Never iterate a `set`, or rely on `hash()`, `id()` or memory addresses, where order can
   affect behaviour or the trace. Use `sorted()` or lists.
6. Dicts keep insertion order, so insertion itself must be deterministic.
7. Anything hashed is serialised as canonical JSON:
   `json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True)`.
   No floats in traced data; use ints or strings.
8. `PYTHONHASHSEED=0` is required. The CLI re-execs itself with it set. `run()` raises if it
   is not `0`.
9. Replay divergence is never silent. Any mismatch raises `DivergenceError` with the first
   differing event index.
10. Every behaviour has a test. No determinism test may be skipped, xfailed, retried or
    loosened. A flaky test is a determinism bug.
11. Runtime dependencies: Python standard library only. Dev dependencies: `pytest`,
    `hypothesis`, `ruff`, `mypy`.
12. Python 3.11+, fully type-annotated, `mypy --strict` clean, `ruff` clean. No `print` in
    library code.
13. No module-level mutable state in `simharness` or in scenarios. Each run starts from a
    clean state.

Rule violations surface as `NondeterminismError` from the runtime guards, or as
`DivergenceError` from replay.

## Recorder boundary

Recording adapters (`simharness.record`, the Kafka and Postgres shadow recorders, live
`ConsumerIO` implementations) run outside `sim_guards` and may use real time, files and
clients; that is how a real run is observed. What they write is still deterministic: a
hash-chained tape with secrets redacted and an explicit nondeterminism inventory, so
replay can prove the tape was complete (perturbed clocks must not change the outcome).
Any pipeline program executed **inside** a run, including a taped replay, must still obey
rules 1-13. It may only use its `ConsumerIO` ports, which the simulator backs with virtual
time, a tape and `SimDisk`.
