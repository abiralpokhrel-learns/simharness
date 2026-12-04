"""Deterministic simulation loop, virtual clock, tasks, futures and queues.

Tasks are plain coroutines driven with ``send(None)``. Awaitables yield scheduler wait
objects; the loop never blocks and never reads real time. Time is an integer number of
nanoseconds and every scheduling decision is drawn from the ``sched`` RNG stream.
"""

from __future__ import annotations

import contextlib
import heapq
import random
from collections import deque
from collections.abc import Coroutine, Generator
from typing import Any, Generic, TypeVar, cast

from simharness.trace import Event as TraceEvent
from simharness.trace import Trace

RNG_STREAMS = frozenset({"sched", "net", "disk", "faults", "app"})

STOP_IDLE = "idle"
STOP_TIME_LIMIT = "time_limit"
STOP_EVENT_LIMIT = "event_limit"

DEFAULT_UNTIL_NS = 60_000_000_000
DEFAULT_MAX_EVENTS = 100_000

T = TypeVar("T")


class CancelledError(Exception):
    """Raised when awaiting a cancelled future."""


class NodeKilled(Exception):  # noqa: N818 - name fixed by the specification
    """Raised at a task's await point when its node is killed."""


class ChildCrashedError(Exception):
    """Raised in a parent task when a child task crashes."""

    def __init__(self, child: Task) -> None:
        self.child = child
        super().__init__(f"child task crashed: {child.name}")


def _require_ns(value: object, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{field} must be an int number of nanoseconds")
    if value < 0:
        raise ValueError(f"{field} must be non-negative")
    return value


class _Sleep:
    __slots__ = ("wake_ns",)

    def __init__(self, wake_ns: int) -> None:
        self.wake_ns = wake_ns

    def __await__(self) -> Generator[Any, Any, None]:
        yield self


class _FutureWait:
    __slots__ = ("future",)

    def __init__(self, future: Future[Any]) -> None:
        self.future = future


class _EventWait:
    __slots__ = ("event",)

    def __init__(self, event: Event) -> None:
        self.event = event


class Task:
    """A coroutine managed by a SimLoop."""

    __slots__ = (
        "_coro",
        "_exception",
        "_loop",
        "cancelled",
        "crash_parent",
        "done",
        "name",
        "node",
    )

    def __init__(
        self,
        loop: SimLoop,
        coro: Coroutine[Any, Any, Any],
        *,
        name: str,
        node: str,
        crash_parent: Task | None = None,
    ) -> None:
        self._loop = loop
        self._coro = coro
        self.name = name
        self.node = node
        self.done = False
        self.cancelled = False
        self.crash_parent = crash_parent
        self._exception: BaseException | None = None

    @property
    def exception(self) -> BaseException | None:
        """The exception that ended the task, if any. Only valid once done."""
        if not self.done:
            raise RuntimeError(f"task {self.name!r} is still running")
        return self._exception

    def cancel(self) -> None:
        """Close the coroutine without raising into it. Idempotent."""
        if self.done:
            return
        self._coro.close()
        self.done = True
        self.cancelled = True
        self._exception = None


class Future(Generic[T]):
    """A single-assignment value that wakes its waiters in FIFO order."""

    __slots__ = ("_cancelled", "_done", "_loop", "_result", "_watchers")

    def __init__(self, loop: SimLoop) -> None:
        self._loop = loop
        self._done = False
        self._cancelled = False
        self._result: T | None = None
        self._watchers: deque[Task] = deque()

    def __await__(self) -> Generator[Any, Any, T]:
        if not self._done:
            task = self._loop.current_task
            self._watchers.append(task)
            try:
                yield _FutureWait(self)
            finally:
                if not self._done:
                    with contextlib.suppress(ValueError):
                        self._watchers.remove(task)
        return self._value()

    @property
    def done(self) -> bool:
        return self._done

    @property
    def cancelled(self) -> bool:
        return self._cancelled

    def set_result(self, value: T) -> None:
        """Finish the future and schedule its waiters."""
        if self._done:
            raise RuntimeError("future is already finished")
        self._done = True
        self._result = value
        self._wake_watchers()

    def cancel(self) -> bool:
        """Cancel an unfinished future. Returns True if it was cancelled."""
        if self._done:
            return False
        self._done = True
        self._cancelled = True
        self._wake_watchers()
        return True

    def _value(self) -> T:
        if not self._done:
            raise RuntimeError("future is not finished")
        if self._cancelled:
            raise CancelledError("future was cancelled")
        return cast(T, self._result)

    def _wake_watchers(self) -> None:
        while self._watchers:
            task = self._watchers.popleft()
            if not task.done:
                self._loop._wake(task, source="future")


class Event:
    """A level-triggered flag whose waiters wake in FIFO order."""

    __slots__ = ("_flag", "_loop", "_waiters")

    def __init__(self, loop: SimLoop) -> None:
        self._loop = loop
        self._flag = False
        self._waiters: deque[Task] = deque()

    def __await__(self) -> Generator[Any, Any, None]:
        if not self._flag:
            task = self._loop.current_task
            self._waiters.append(task)
            try:
                yield _EventWait(self)
            finally:
                if task in self._waiters:
                    self._waiters.remove(task)

    def is_set(self) -> bool:
        return self._flag

    def set(self) -> None:
        """Set the flag and wake every current waiter."""
        if self._flag:
            return
        self._flag = True
        while self._waiters:
            task = self._waiters.popleft()
            if not task.done:
                self._loop._wake(task, source="event")

    def clear(self) -> None:
        self._flag = False


class Queue(Generic[T]):
    """An unbounded FIFO queue. ``get`` is awaitable; ``put`` is synchronous."""

    __slots__ = ("_getters", "_items", "_loop")

    def __init__(self, loop: SimLoop) -> None:
        self._loop = loop
        self._items: deque[T] = deque()
        self._getters: deque[Future[None]] = deque()

    def __len__(self) -> int:
        return len(self._items)

    def empty(self) -> bool:
        return not self._items

    def put(self, item: T) -> None:
        """Append an item and wake one waiter, if any."""
        self._items.append(item)
        while self._getters:
            getter = self._getters.popleft()
            if not getter.done:
                getter.set_result(None)
                break

    async def get(self) -> T:
        """Wait for and remove the oldest item."""
        while not self._items:
            waiter: Future[None] = Future(self._loop)
            self._getters.append(waiter)
            try:
                await waiter
            finally:
                if not waiter.done:
                    with contextlib.suppress(ValueError):
                        self._getters.remove(waiter)
        return self._items.popleft()

    def try_get(self) -> T | None:
        """Remove the oldest item without blocking, or return None when empty."""
        if not self._items:
            return None
        return self._items.popleft()


class SimLoop:
    """Deterministic event loop with a virtual clock."""

    def __init__(self, seed: int) -> None:
        if isinstance(seed, bool) or not isinstance(seed, int):
            raise TypeError("seed must be an int")
        self.seed = seed
        self.trace = Trace()
        self._now_ns = 0
        self._ready: list[Task] = []
        self._timers: list[tuple[int, int, Task]] = []
        self._timer_seq = 0
        self._tasks: list[Task] = []
        self._rngs: dict[str, random.Random] = {}
        self._current: Task | None = None
        self._steps = 0
        self._running = False
        self._stop_reason: str | None = None

    @property
    def now_ns(self) -> int:
        """Current virtual time in nanoseconds."""
        return self._now_ns

    @property
    def stop_reason(self) -> str | None:
        """Reason returned by the last run, or None before the first run."""
        return self._stop_reason

    @property
    def current_task(self) -> Task:
        """The task currently executing. Raises outside a task step."""
        if self._current is None:
            raise RuntimeError("no task is currently executing")
        return self._current

    @property
    def tasks(self) -> tuple[Task, ...]:
        """All tasks in spawn order."""
        return tuple(self._tasks)

    def rng(self, stream: str) -> random.Random:
        """Return the seeded RNG for one stream, creating it on first use."""
        if stream not in RNG_STREAMS:
            raise ValueError(f"unknown RNG stream: {stream!r}")
        generator = self._rngs.get(stream)
        if generator is None:
            generator = random.Random(f"{self.seed}:{stream}")
            self._rngs[stream] = generator
        return generator

    def spawn(
        self,
        coro: Coroutine[Any, Any, Any],
        *,
        name: str,
        node: str,
        crash_parent: Task | None = None,
    ) -> Task:
        """Register a coroutine as a ready task."""
        task = Task(self, coro, name=name, node=node, crash_parent=crash_parent)
        self._tasks.append(task)
        self._ready.append(task)
        self.log("sched", node=node, action="spawn", task=name)
        return task

    def sleep(self, ns: int) -> _Sleep:
        """Return an awaitable that sleeps for a virtual duration."""
        _require_ns(ns, "ns")
        return _Sleep(self._now_ns + ns)

    def cancel_node(self, node: str) -> None:
        """Cancel every unfinished task belonging to a node."""
        for task in self._tasks:
            if task.node == node and not task.done:
                if task is self._current:
                    raise RuntimeError("cannot cancel the currently running task")
                task.cancel()
                self.log("sched", node=node, action="cancel", task=task.name)

    def log(self, kind: str, *, node: str | None = None, **detail: Any) -> TraceEvent:
        """Append a trace event at the current virtual time."""
        event_node = self._current.node if node is None and self._current else (node or "")
        return self.trace.log(self._now_ns, kind, event_node, **detail)

    def run(self, until_ns: int, max_events: int) -> str:
        """Run until idle, the time limit, or the event limit; return the reason."""
        _require_ns(until_ns, "until_ns")
        if isinstance(max_events, bool) or not isinstance(max_events, int) or max_events <= 0:
            raise ValueError("max_events must be a positive int")
        if self._running:
            raise RuntimeError("loop is already running")
        self._running = True
        self._stop_reason = None
        self._steps = 0
        reason = STOP_IDLE
        try:
            while True:
                self._discard_finished_ready()
                self._discard_finished_timers()
                if not self._ready and not self._timers:
                    reason = STOP_IDLE
                    break
                if not self._ready:
                    next_wake = self._timers[0][0]
                    if next_wake > until_ns:
                        reason = STOP_TIME_LIMIT
                        break
                    self._advance_clock()
                if self._steps >= max_events:
                    reason = STOP_EVENT_LIMIT
                    break
                index = self.rng("sched").randrange(len(self._ready))
                task = self._ready.pop(index)
                self._step(task)
        finally:
            self._running = False
        self._stop_reason = reason
        self.log("stop", reason=reason)
        return reason

    def _drive_once(self, task: Task) -> None:
        """Send one step into a task and react to what it yielded."""
        self._current = task
        try:
            suspension = task._coro.send(None)
        except StopIteration:
            task.done = True
        except NodeKilled:
            task.done = True
            task.cancelled = True
        except BaseException as exc:
            self._crash(task, exc)
        else:
            self._handle_suspension(task, suspension)
        finally:
            self._current = None

    def _step(self, task: Task) -> None:
        self._steps += 1
        self.log("sched", node=task.node, action="run", task=task.name)
        self._drive_once(task)

    def _handle_suspension(self, task: Task, suspension: Any) -> None:
        if isinstance(suspension, _Sleep):
            heapq.heappush(self._timers, (suspension.wake_ns, self._timer_seq, task))
            self._timer_seq += 1
            return
        if isinstance(suspension, _FutureWait):
            return
        if isinstance(suspension, _EventWait):
            return
        self._crash(task, TypeError(f"task yielded an unsupported wait object: {suspension!r}"))

    def _crash(self, task: Task, exc: BaseException) -> None:
        stack: list[tuple[Task, BaseException]] = [(task, exc)]
        while stack:
            current, error = stack.pop()
            if current.done:
                continue
            current.done = True
            current._exception = error
            self.log(
                "sched",
                node=current.node,
                action="crash",
                task=current.name,
                error=type(error).__name__,
                message=str(error),
            )
            parent = current.crash_parent
            if parent is not None and not parent.done:
                stack.append((parent, ChildCrashedError(current)))
            for other in self._tasks:
                if other.crash_parent is current and not other.done:
                    stack.append((other, ChildCrashedError(current)))

    def _wake(self, task: Task, *, source: str) -> None:
        self._ready.append(task)
        self.log("sched", node=task.node, action="wake", task=task.name, source=source)

    def _discard_finished_ready(self) -> None:
        if any(task.done for task in self._ready):
            self._ready = [task for task in self._ready if not task.done]

    def _discard_finished_timers(self) -> None:
        while self._timers and self._timers[0][2].done:
            heapq.heappop(self._timers)

    def _advance_clock(self) -> None:
        wake_ns = self._timers[0][0]
        self._now_ns = wake_ns
        while self._timers and self._timers[0][0] == wake_ns:
            _, _, task = heapq.heappop(self._timers)
            if not task.done:
                self._ready.append(task)
