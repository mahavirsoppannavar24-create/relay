"""Bounded re-sequencing of carrier frames by sequence number.

Telnyx documents that media-stream frames may arrive out of order, that ``sequence_number``
is for ordering only (numbers can be skipped, and two frames can share one), and that
``connected``/``error`` frames carry none. So the buffer can never wait for a "missing"
number: it releases

* immediately, any frame that is contiguous with what was already released
  (``seq <= last_released + 1``) -- the in-order case costs no latency;
* the lowest held frame once more than ``window`` frames are held;
* the lowest held frames, in order, once any held frame has waited ``max_delay_s``.

A frame whose number is below the last released one arrived after the window gave up on it
(``is_late``); the caller decides what to do with it (drop media, still deliver control
frames). Ties keep arrival order, so frames sharing a number are never reordered or lost.
"""

from __future__ import annotations

import heapq
import itertools
from dataclasses import dataclass, field


@dataclass(order=True, slots=True)
class _Held[T]:
    seq: int
    arrival: int
    at: float = field(compare=False)
    item: T = field(compare=False)


class ReorderBuffer[T]:
    def __init__(self, *, window: int = 5, max_delay_s: float = 0.060, after: int = 0) -> None:
        if window < 0 or max_delay_s < 0:
            raise ValueError("window and max_delay_s must be non-negative")
        self._window = window
        self._max_delay_s = max_delay_s
        self._last = after
        self._heap: list[_Held[T]] = []
        self._arrivals = itertools.count()

    @property
    def last_released(self) -> int:
        return self._last

    @property
    def held(self) -> int:
        return len(self._heap)

    def is_late(self, seq: int) -> bool:
        return seq < self._last

    def offer(self, seq: int, item: T, now: float) -> list[T]:
        """Add a frame that is not late; return the frames now releasable, in order."""
        if self.is_late(seq):
            raise ValueError(f"sequence {seq} is behind the release point {self._last}")
        heapq.heappush(self._heap, _Held(seq, next(self._arrivals), now, item))
        return self._release(now)

    def expire(self, now: float) -> list[T]:
        return self._release(now)

    def next_deadline(self) -> float | None:
        if not self._heap:
            return None
        return min(h.at for h in self._heap) + self._max_delay_s

    def drain(self) -> list[T]:
        out: list[T] = []
        while self._heap:
            held = heapq.heappop(self._heap)
            self._last = max(self._last, held.seq)
            out.append(held.item)
        return out

    def _release(self, now: float) -> list[T]:
        out: list[T] = []
        while self._heap:
            lowest = self._heap[0]
            contiguous = lowest.seq <= self._last + 1
            overfull = len(self._heap) > self._window
            expired = min(h.at for h in self._heap) + self._max_delay_s <= now
            if not (contiguous or overfull or expired):
                break
            heapq.heappop(self._heap)
            self._last = max(self._last, lowest.seq)
            out.append(lowest.item)
        return out
