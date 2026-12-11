"""Time sources.

Two notions of time are kept separate on purpose:

* ``monotonic()`` -- seconds on the running event loop's clock. All real-time scheduling
  (silence timers, debounce, pacing, timeouts) uses this, so the deterministic test loop
  (``tests/testkit/virtual_time.py``) controls every timer in the voice engine.
* ``now()`` -- timezone-aware UTC wall time for persisted timestamps.

Workflow code never uses either; it uses ``temporalio.workflow.now()``.
"""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime, timedelta
from typing import Protocol


class Clock(Protocol):
    def now(self) -> datetime: ...

    def monotonic(self) -> float: ...


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(UTC)

    def monotonic(self) -> float:
        try:
            return asyncio.get_running_loop().time()
        except RuntimeError:
            return time.monotonic()


class LoopClock:
    """Wall time derived from the event loop clock, anchored once.

    Used by voice sessions so that persisted timestamps and loop-relative timers agree
    exactly (and are deterministic under the virtual-time loop). Drift against the system
    clock over a single call is negligible.
    """

    def __init__(self, anchor: datetime | None = None) -> None:
        self._loop = asyncio.get_running_loop()
        self._anchor_wall = anchor if anchor is not None else datetime.now(UTC)
        if self._anchor_wall.tzinfo is None:
            raise ValueError("anchor must be timezone-aware")
        self._anchor_loop = self._loop.time()

    def now(self) -> datetime:
        return self._anchor_wall + timedelta(seconds=self._loop.time() - self._anchor_loop)

    def monotonic(self) -> float:
        return self._loop.time()
