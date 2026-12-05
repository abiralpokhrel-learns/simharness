"""Committed tapes pin the on-disk format for second-language writers.

A future Rust or Go writer is validated by reproducing these exact hashes and
record counts.  The segmented tape's hash is the logical hash chain, so it does
not depend on the compression codec or the dedup layout.
"""

from __future__ import annotations

import json
from pathlib import Path

from simharness.kafka import verify_shadow_tape
from simharness.postgres import verify_postgres_tape
from simharness.tape import Tape

GOLDEN_DIR = Path(__file__).with_name("golden_tapes")


def test_v1_delivery_golden_tape() -> None:
    tape = Tape.load(GOLDEN_DIR / "delivery-v1.jsonl")
    assert tape.hash == "88bf13c2da280eebb42b783d204f017353fcb3400f29b25ed53eb1d356c0f279"
    assert len(tape.deliveries) == 3
    assert len(tape.events) == 0
    assert [delivery.payload for delivery in tape.deliveries] == [
        b'{"rows":[{"id":1}]}',
        b'{"rows":[{"id":2}]}',
        b'{"rows":[{"id":3}]}',
    ]


def test_v2_kafka_golden_tape() -> None:
    tape = Tape.load(GOLDEN_DIR / "kafka-v2.jsonl")
    assert tape.hash == "c964546279bd9b9c7c3e33e125b6bc454a41e16ec8170924cc47fd3b952abb82"
    assert len(tape.events) == 5
    assert len(tape.deliveries) == 0
    summary = verify_shadow_tape(tape)
    assert summary.polls == 1
    assert summary.records == 1
    assert summary.commits == 1


def test_v2_postgres_golden_tape() -> None:
    tape = Tape.load(GOLDEN_DIR / "postgres-v2.jsonl")
    assert tape.hash == "32e71d78cee1b43230e2b3e31de322b3e5294d2933bc1adcdeb10467d21ceb09"
    assert len(tape.events) == 5
    assert len(tape.deliveries) == 0
    summary = verify_postgres_tape(tape)
    assert summary.connects == 1
    assert summary.executes == 2
    assert summary.commits == 1


def test_segmented_golden_tape() -> None:
    path = GOLDEN_DIR / "segmented-v1"
    tape = Tape.load(path)
    assert tape.hash == "7b78fc43a342a52633e458a58eef64411570325d53e469633433f9467f982966"
    assert len(tape.deliveries) == 5
    assert len(tape.events) == 0
    manifest = json.loads((path / "manifest.json").read_text(encoding="utf-8"))
    assert [segment["records"] for segment in manifest["segments"]] == [2, 2, 1]
    assert manifest["compression"] == "zlib"
    assert manifest["tape_hash"] == tape.hash
    assert len(list((path / "blobs").iterdir())) == 3
