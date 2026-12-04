"""SimLoop, virtual clock, futures, events and queues."""

from __future__ import annotations

import random
import time
from collections.abc import Coroutine, Generator
from typing import Any

import pytest

from simharness.loop import (
    STOP_EVENT_LIMIT,
    STOP_IDLE,
    STOP_TIME_LIMIT,
    ChildCrashedError,
    Event,
    Future,
    Queue,
    SimLoop,
)


async def ticker(loop: SimLoop, name: str, ticks: int) -> None:
    for tick in range(ticks):
        await loop.sleep(loop.rng("app").randrange(0, 5_000_000))
        loop.log("app", action="tick", task=name, tick=tick)


def run_toy(seed: int) -> tuple[str, str]:
    loop = SimLoop(seed)
    loop.spawn(ticker(loop, "a", 8), name="a", node="n1")
    loop.spawn(ticker(loop, "b", 8), name="b", node="n1")
    loop.spawn(ticker(loop, "c", 8), name="c", node="n2")
    reason = loop.run(until_ns=10_000_000_000, max_events=10_000)
    return loop.trace.hash, reason


def test_same_seed_produces_the_same_trace() -> None:
    first = run_toy(42)
    second = run_toy(42)
    assert first == second


def test_seeds_produce_many_distinct_traces() -> None:
    hashes = {run_toy(seed)[0] for seed in range(1000)}
    assert len(hashes) >= 50


def test_virtual_day_finishes_in_under_two_real_seconds() -> None:
    loop = SimLoop(42)

    async def day() -> None:
        for _ in range(24):
            await loop.sleep(3_600_000_000_000)

    loop.spawn(day(), name="day", node="n1")
    started = time.perf_counter()
    reason = loop.run(until_ns=86_400_000_000_000, max_events=100)
    elapsed = time.perf_counter() - started

    assert reason == STOP_IDLE
    assert loop.now_ns == 86_400_000_000_000
    assert elapsed < 2.0


def test_idle_stop_reason_and_stop_event() -> None:
    loop = SimLoop(0)

    async def noop() -> None:
        return

    loop.spawn(noop(), name="noop", node="n")
    assert loop.run(until_ns=1_000, max_events=10) == STOP_IDLE
    stop = loop.trace.events[-1]
    assert stop.kind == "stop"
    assert stop.detail == {"reason": STOP_IDLE}


def test_time_limit_does_not_advance_past_the_limit() -> None:
    loop = SimLoop(1)

    async def sleeper() -> None:
        await loop.sleep(100)

    loop.spawn(sleeper(), name="s", node="n")
    assert loop.run(until_ns=50, max_events=10) == STOP_TIME_LIMIT
    assert loop.now_ns == 0


def test_event_limit_reports_a_possible_livelock() -> None:
    loop = SimLoop(2)

    async def napper() -> None:
        while True:
            await loop.sleep(1)

    loop.spawn(napper(), name="napper", node="n")
    assert loop.run(until_ns=1_000, max_events=3) == STOP_EVENT_LIMIT
    for task in loop.tasks:
        task.cancel()


def test_rng_streams_are_seeded_and_independent() -> None:
    loop = SimLoop(7)
    actual = [loop.rng("app").randrange(1000) for _ in range(10)]
    reference = random.Random("7:app")
    expected = [reference.randrange(1000) for _ in range(10)]

    assert actual == expected
    assert loop.rng("app") is loop.rng("app")
    assert loop.rng("net").randrange(1000) == random.Random("7:net").randrange(1000)


def test_unknown_rng_stream_is_rejected() -> None:
    with pytest.raises(ValueError, match="unknown RNG stream"):
        SimLoop(0).rng("bogus")


def test_invalid_time_and_seed_inputs_are_rejected() -> None:
    with pytest.raises(TypeError, match="seed must be an int"):
        SimLoop(True)

    loop = SimLoop(0)
    with pytest.raises(TypeError, match="until_ns must be an int"):
        loop.run(True, 10)
    with pytest.raises(ValueError, match="max_events"):
        loop.run(10, 0)


def test_virtual_time_is_integer_nanoseconds_in_the_trace() -> None:
    loop = SimLoop(0)

    async def sleeper() -> None:
        await loop.sleep(5)
        loop.log("app", action="after", now=loop.now_ns)

    loop.spawn(sleeper(), name="s", node="n")
    assert loop.run(until_ns=10, max_events=10) == STOP_IDLE

    app_events = [event for event in loop.trace.events if event.kind == "app"]
    assert len(app_events) == 1
    assert app_events[0].t_ns == 5
    assert app_events[0].detail == {"action": "after", "now": 5}


def test_future_waiters_wake_in_fifo_order() -> None:
    loop = SimLoop(3)
    future: Future[None] = Future(loop)

    async def waiter(name: str) -> None:
        loop.log("app", action="register", task=name)
        await future

    async def setter() -> None:
        await loop.sleep(10)
        future.set_result(None)

    for name in ("first", "second", "third"):
        loop.spawn(waiter(name), name=name, node="n")
    loop.spawn(setter(), name="setter", node="n")

    assert loop.run(until_ns=100, max_events=100) == STOP_IDLE

    registered = [
        event.detail["task"]
        for event in loop.trace.events
        if event.kind == "app" and event.detail.get("action") == "register"
    ]
    woken = [
        event.detail["task"]
        for event in loop.trace.events
        if event.kind == "sched" and event.detail.get("source") == "future"
    ]
    assert len(registered) == 3
    assert woken == registered


def test_future_cancel_raises_on_await() -> None:
    loop = SimLoop(4)
    future: Future[int] = Future(loop)
    future.cancel()

    async def waiter() -> None:
        await future

    task = loop.spawn(waiter(), name="w", node="n")
    assert loop.run(until_ns=10, max_events=10) == STOP_IDLE
    assert isinstance(task.exception, Exception)


def test_queue_preserves_fifo_order() -> None:
    loop = SimLoop(5)
    queue: Queue[int] = Queue(loop)
    received: list[int] = []

    async def producer() -> None:
        for value in range(5):
            queue.put(value)

    async def consumer() -> None:
        for _ in range(5):
            received.append(await queue.get())

    loop.spawn(producer(), name="producer", node="n")
    loop.spawn(consumer(), name="consumer", node="n")

    assert loop.run(until_ns=100, max_events=100) == STOP_IDLE
    assert received == [0, 1, 2, 3, 4]
    assert queue.empty()


def test_queue_try_get_is_non_blocking() -> None:
    loop = SimLoop(5)
    queue: Queue[str] = Queue(loop)
    assert queue.try_get() is None

    queue.put("a")
    queue.put("b")
    assert queue.try_get() == "a"
    assert queue.try_get() == "b"
    assert queue.try_get() is None
    assert queue.empty()


def test_event_set_before_wait_does_not_block() -> None:
    loop = SimLoop(6)
    event = Event(loop)
    event.set()

    async def waiter() -> None:
        await event

    loop.spawn(waiter(), name="w", node="n")
    assert loop.run(until_ns=10, max_events=10) == STOP_IDLE


def test_event_clear_makes_waiters_block() -> None:
    loop = SimLoop(6)
    event = Event(loop)
    event.set()
    event.clear()
    resumed: list[str] = []

    async def waiter() -> None:
        await event
        resumed.append("woken")

    async def setter() -> None:
        await loop.sleep(10)
        event.set()

    loop.spawn(waiter(), name="w", node="n")
    loop.spawn(setter(), name="setter", node="n")

    assert loop.run(until_ns=100, max_events=100) == STOP_IDLE
    assert resumed == ["woken"]


def test_task_exception_is_recorded_in_the_trace() -> None:
    loop = SimLoop(7)

    async def boom() -> None:
        await loop.sleep(1)
        raise ValueError("boom")

    task = loop.spawn(boom(), name="boom", node="n")
    assert loop.run(until_ns=100, max_events=100) == STOP_IDLE

    assert task.done
    assert isinstance(task.exception, ValueError)
    crashes = [
        event
        for event in loop.trace.events
        if event.kind == "sched" and event.detail.get("action") == "crash"
    ]
    assert len(crashes) == 1
    assert crashes[0].detail["error"] == "ValueError"


def test_child_crash_propagates_to_parent() -> None:
    loop = SimLoop(8)

    async def child() -> None:
        raise RuntimeError("child failed")

    async def parent() -> None:
        loop.spawn(child(), name="child", node="n", crash_parent=loop.current_task)
        await loop.sleep(100)

    parent_task = loop.spawn(parent(), name="parent", node="n")
    assert loop.run(until_ns=1_000, max_events=100) == STOP_IDLE

    assert parent_task.done
    assert isinstance(parent_task.exception, ChildCrashedError)


def test_cancel_node_closes_its_tasks() -> None:
    loop = SimLoop(9)
    started: list[str] = []

    async def victim() -> None:
        started.append("start")
        await loop.sleep(100)
        started.append("end")

    async def killer() -> None:
        await loop.sleep(10)
        loop.cancel_node("n1")

    victim_task = loop.spawn(victim(), name="victim", node="n1")
    loop.spawn(killer(), name="killer", node="control")

    assert loop.run(until_ns=1_000, max_events=100) == STOP_IDLE
    assert started == ["start"]
    assert victim_task.cancelled
    cancels = [
        event
        for event in loop.trace.events
        if event.kind == "sched" and event.detail.get("action") == "cancel"
    ]
    assert [event.detail["task"] for event in cancels] == ["victim"]


def test_unsupported_awaitable_crashes_the_task() -> None:
    loop = SimLoop(10)

    class BadAwait:
        def __await__(self) -> Generator[Any, Any, None]:
            yield object()

    async def bad() -> None:
        await BadAwait()

    task = loop.spawn(bad(), name="bad", node="n")
    assert loop.run(until_ns=10, max_events=10) == STOP_IDLE
    assert isinstance(task.exception, TypeError)


def test_spawn_accepts_coroutine_objects_for_mypy() -> None:
    loop = SimLoop(11)

    async def noop() -> None:
        return

    coro: Coroutine[Any, Any, None] = noop()
    loop.spawn(coro, name="noop", node="n")
    assert loop.run(until_ns=10, max_events=10) == STOP_IDLE
