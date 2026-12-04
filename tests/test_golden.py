"""Committed seed-to-hash files must replay on every supported platform."""

from __future__ import annotations

from pathlib import Path

import pytest

from golden_scenario import golden_run

GOLDEN_DIR = Path(__file__).with_name("golden")


@pytest.mark.parametrize("seed", range(10))
def test_golden_trace_hash(seed: int) -> None:
    path = GOLDEN_DIR / f"seed_{seed}.hash"
    assert path.exists(), f"missing golden hash for seed {seed}"
    expected = path.read_text(encoding="utf-8").strip()
    assert len(expected) == 64
    assert golden_run(seed) == expected
