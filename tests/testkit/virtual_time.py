"""Deterministic virtual-time event loop for tests.

``VirtualTimeLoop`` is an asyncio event loop whose clock only moves when every task is
blocked: instead of sleeping in ``select()``, it jumps straight to the next scheduled timer.
Consequences:

* every asyncio timer (``sleep``, ``wait_for``, ``timeout``, ``call_later``) is exact and
  instantaneous in wall time, so a 30-second call simulation runs in milliseconds;
* execution order is a pure function of the program (asyncio's ready queue is FIFO and
  there is no real I/O), so a race found once reproduces every time;
* a state in which no task can make progress and no timer is pending raises
  ``VirtualLoopDeadlock`` (listing the stuck tasks) instead of hanging the test run.

Restrictions: no real sockets, subprocesses or threads (``run_in_executor``) under this loop.
Provider doubles in ``tests.testkit.realtime`` respect this.
"""

from __future__ import annotations

import asyncio
import io
import selectors
import traceback
from collections.abc import Callable, Coroutine, Mapping
from typing import Any

MAX_VIRTUAL_SECONDS = 7 * 24 * 3600.0


class VirtualLoopDeadlock(RuntimeError):
    pass


class LeakedTasks(AssertionError):
    pass


def _fd(fileobj: Any) -> int:
    return fileobj if isinstance(fileobj, int) else int(fileobj.fileno())


class _VirtualSelector(selectors.BaseSelector):
    def __init__(self, loop: VirtualTimeLoop) -> None:
        self._loop = loop
        self._keys: dict[int, selectors.SelectorKey] = {}

    def register(self, fileobj: Any, events: int, data: Any = None) -> selectors.SelectorKey:
        key = selectors.SelectorKey(fileobj, _fd(fileobj), events, data)
        self._keys[key.fd] = key
        return key

    def unregister(self, fileobj: Any) -> selectors.SelectorKey:
        return self._keys.pop(_fd(fileobj))

    def modify(self, fileobj: Any, events: int, data: Any = None) -> selectors.SelectorKey:
        self.unregister(fileobj)
        return self.register(fileobj, events, data)

    def select(self, timeout: float | None = None) -> list[tuple[selectors.SelectorKey, int]]:
        if timeout is None:
            raise VirtualLoopDeadlock(
                "virtual-time loop is idle with no pending timers; tasks are waiting on "
                "events that can never happen:\n" + _describe_tasks(self._loop)
            )
        if timeout > 0:
            self._loop.advance(timeout)
        return []

    def close(self) -> None:
        self._keys.clear()

    def get_key(self, fileobj: Any) -> selectors.SelectorKey:
        try:
            return self._keys[_fd(fileobj)]
        except KeyError:
            raise KeyError(f"{fileobj!r} is not registered") from None

    def get_map(self) -> Mapping[Any, selectors.SelectorKey]:
        return dict(self._keys)


def _describe_tasks(loop: asyncio.AbstractEventLoop) -> str:
    out = io.StringIO()
    for task in asyncio.all_tasks(loop):
        if task.done():
            continue
        out.write(f"- {task.get_name()}: {task.get_coro()!r}\n")
        for frame in task.get_stack(limit=3):
            out.write("    " + "".join(traceback.format_stack(frame, limit=1)).strip() + "\n")
    return out.getvalue() or "(no tasks)"


class VirtualTimeLoop(asyncio.SelectorEventLoop):
    def __init__(self, start: float = 0.0) -> None:
        self._virtual_now = start
        super().__init__(selector=_VirtualSelector(self))

    def time(self) -> float:
        return self._virtual_now

    def advance(self, seconds: float) -> None:
        if seconds < 0:
            raise ValueError("virtual time cannot move backwards")
        self._virtual_now += seconds
        if self._virtual_now > MAX_VIRTUAL_SECONDS:
            raise VirtualLoopDeadlock(
                "virtual time exceeded one week; a timer loop is probably spinning:\n"
                + _describe_tasks(self)
            )


async def _settle() -> None:
    for _ in range(3):
        await asyncio.sleep(0)


def run_virtual[T](
    main: Callable[[], Coroutine[Any, Any, T]],
    *,
    check_leaks: bool = True,
    start: float = 0.0,
) -> T:
    """Run ``main()`` to completion on a fresh ``VirtualTimeLoop``.

    With ``check_leaks`` (default), any task still pending after ``main`` returns is a test
    failure: the code under test promised structured concurrency.
    """
    loop = VirtualTimeLoop(start)
    try:
        result = loop.run_until_complete(main())
        # Let finalizers of abandoned async generators (scheduled as tasks by the loop's
        # asyncgen hooks) run before deciding what leaked.
        loop.run_until_complete(_settle())
        loop.run_until_complete(loop.shutdown_asyncgens())
        if check_leaks:
            pending = [t for t in asyncio.all_tasks(loop) if not t.done()]
            if pending:
                description = _describe_tasks(loop)
                for task in pending:
                    task.cancel()
                loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                raise LeakedTasks(f"{len(pending)} task(s) outlived the test body:\n{description}")
        return result
    finally:
        try:
            loop.run_until_complete(loop.shutdown_asyncgens())
        finally:
            loop.close()


def now() -> float:
    """Current virtual time (seconds) of the running loop."""
    return asyncio.get_running_loop().time()
