# simharness

A zero-dependency Python library and CLI that runs data-pipeline logic on a deterministic
simulated runtime. It injects faults, checks data invariants, shrinks failures to a minimal
fault sequence, and replays any run exactly from its seed.

A run is fully determined by `(seed, fault_plan, input_data)`. The same triple always
produces the same trace hash.

## Status

Through **M8 (CLI and report)**: the deterministic loop, guards and linter, simulated
network/disk/nodes, trace replay and golden hashes, the seven built-in invariants, the
`consumer_sink` reference pipeline with its four variants, the ten-fault catalog and
plan generator, the ddmin shrinker, the `run`/`replay`/`shrink`/`report`/`lint`
commands, and the self-contained HTML report exist. Incident import and packaging land
in M9 and M10.

## Install

```console
python -m pip install -e ".[dev]"
```

Runtime dependencies are the Python standard library only (Python 3.11+).

## Development

```console
python -m pytest
python -m ruff check .
python -m mypy --strict src tests examples
```

CI runs the same checks on Ubuntu, macOS, and Windows with Python 3.11 and 3.12.

## Determinism

Read [DETERMINISM.md](DETERMINISM.md) before changing simulation code. Every behaviour has a
test, and a flaky test is treated as a determinism bug.
