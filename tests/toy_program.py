"""Toy program used by subprocess determinism tests."""

from __future__ import annotations

import sys

from simharness.loop import SimLoop


async def _ticker(loop: SimLoop, name: str, ticks: int) -> None:
    for tick in range(ticks):
        await loop.sleep(loop.rng("app").randrange(0, 5_000_000))
        loop.log("app", action="tick", task=name, tick=tick)


def run(seed: int) -> str:
    loop = SimLoop(seed)
    loop.spawn(_ticker(loop, "a", 8), name="a", node="n1")
    loop.spawn(_ticker(loop, "b", 8), name="b", node="n1")
    loop.spawn(_ticker(loop, "c", 8), name="c", node="n2")
    reason = loop.run(until_ns=10_000_000_000, max_events=10_000)
    if reason != "idle":
        raise RuntimeError(f"unexpected stop reason: {reason}")
    return loop.trace.hash


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        raise SystemExit("usage: toy_program.py SEED")
    print(run(int(argv[1])))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
