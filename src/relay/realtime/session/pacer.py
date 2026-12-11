"""Outbound audio pacing.

Frames are sent on absolute deadlines: the estimated carrier playout position is
``base + n * frame`` (``n`` frames sent since ``base``), and the next frame may go out once
it would be at most ``lead_ms`` ahead of that position. Deadlines are recomputed from
``base`` every time, never accumulated from sleeps, so scheduling jitter does not drift the
cadence. When the queue runs dry long enough for the carrier to have played everything
(an underrun), ``base`` is reset to the current time.

Bounding the lead bounds what ``clear`` has to flush and how stale a playback mark can be.
Before the first frame of an utterance is sent, ``prefill_ms`` of it must be queued (or the
utterance must be complete), so a TTS provider that delivers its first chunk and then
stalls does not cause an immediate underrun.

The queue is bounded in audio time (``max_buffer_ms``); producers block in ``put_frame``,
which carries backpressure to the TTS reader and from there to the provider socket. The
pacer itself never waits on anything but its own queue and the transport.

``flush`` is synchronous: it drops every queued frame and mark and kills every utterance
below the given floor, so a TTS reader that is still being cancelled cannot slip a frame in
after the caller sends ``clear``.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass

from relay.domain.errors import TransportClosed
from relay.realtime.audio import AudioFrame
from relay.realtime.contracts import PacingConfig
from relay.realtime.protocols import MediaTransport
from relay.realtime.session.state import TIME_EPSILON_S

log = logging.getLogger(__name__)


@dataclass(slots=True)
class _FrameItem:
    seq: int
    frame: AudioFrame


@dataclass(slots=True)
class _MarkItem:
    seq: int
    name: str


class Pacer:
    def __init__(
        self,
        transport: MediaTransport,
        cfg: PacingConfig,
        *,
        on_first_frame: Callable[[int, float], None],
        on_mark_sent: Callable[[str], None],
    ) -> None:
        if cfg.frame_ms <= 0 or cfg.lead_ms < 0 or cfg.prefill_ms < 0 or cfg.max_buffer_ms <= 0:
            raise ValueError("invalid pacing configuration")
        self._transport = transport
        self._frame_s = cfg.frame_ms / 1000.0
        self._lead_s = cfg.lead_ms / 1000.0
        self._prefill_frames = math.ceil(cfg.prefill_ms / cfg.frame_ms)
        self._max_frames = max(1, cfg.max_buffer_ms // cfg.frame_ms)
        self._on_first_frame = on_first_frame
        self._on_mark_sent = on_mark_sent
        self._items: deque[_FrameItem | _MarkItem] = deque()
        self._queued: dict[int, int] = {}
        self._sent: dict[int, int] = {}
        self._ended: set[int] = set()
        self._started: set[int] = set()
        self._floor = 0
        self._buffered = 0
        self._base: float | None = None
        self._n = 0
        self._changed = asyncio.Event()
        self._space = asyncio.Event()
        self._stopped = False

    # -- producer side

    def _alive(self, seq: int) -> bool:
        return not self._stopped and seq >= self._floor

    async def put_frame(self, seq: int, frame: AudioFrame) -> bool:
        """Queue one frame; blocks while ``max_buffer_ms`` of audio is unsent. Returns False
        (and drops the frame) if the utterance was flushed or the pacer stopped."""
        while self._alive(seq) and self._buffered >= self._max_frames:
            self._space.clear()
            await self._space.wait()
        if not self._alive(seq):
            return False
        self._items.append(_FrameItem(seq, frame))
        self._queued[seq] = self._queued.get(seq, 0) + 1
        self._buffered += 1
        self._changed.set()
        return True

    def put_mark(self, seq: int, name: str) -> bool:
        if not self._alive(seq):
            return False
        self._items.append(_MarkItem(seq, name))
        self._changed.set()
        return True

    def end(self, seq: int) -> None:
        """No more frames will be queued for ``seq`` (lifts the prefill requirement)."""
        self._ended.add(seq)
        self._changed.set()

    def flush(self, *, floor: int) -> int:
        """Drop everything queued and every utterance numbered below ``floor``; returns the
        number of frames dropped (synthesized audio that will never be played)."""
        dropped = sum(1 for item in self._items if isinstance(item, _FrameItem))
        self._items.clear()
        self._queued.clear()
        self._buffered = 0
        self._floor = max(self._floor, floor)
        self._base = None  # the carrier buffer is about to be emptied by clear
        self._n = 0
        self._space.set()
        self._changed.set()
        return dropped

    def stop(self) -> None:
        self._stopped = True
        self._items.clear()
        self._buffered = 0
        self._space.set()
        self._changed.set()

    # -- queries

    def frames_sent(self, seq: int) -> int:
        return self._sent.get(seq, 0)

    def buffered_ms(self) -> float:
        return self._buffered * self._frame_s * 1000.0

    def estimated_drain_at(self) -> float:
        """Loop time by which the carrier should have played everything queued so far."""
        now = asyncio.get_running_loop().time()
        playout_end = now if self._base is None else self._base + self._n * self._frame_s
        return max(playout_end, now) + self._buffered * self._frame_s

    # -- the pacing task

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        while not self._stopped:
            item = self._items[0] if self._items else None
            if item is None:
                await self._wait(None)
                continue
            if isinstance(item, _MarkItem):
                self._items.popleft()
                await self._send_mark(item.name)
                continue
            seq = item.seq
            if (
                seq not in self._started
                and self._queued.get(seq, 0) < self._prefill_frames
                and seq not in self._ended
            ):
                await self._wait(None)
                continue
            now = loop.time()
            if self._base is None or now > self._base + self._n * self._frame_s:
                self._base, self._n = now, 0
            due = self._base + self._n * self._frame_s - self._lead_s
            if now + TIME_EPSILON_S < due:
                await self._wait(due)
                continue
            self._items.popleft()
            self._queued[seq] -= 1
            self._buffered -= 1
            if self._buffered < self._max_frames:
                self._space.set()
            self._n += 1
            first = seq not in self._started
            self._started.add(seq)
            if not await self._send_audio(item.frame):
                return
            self._sent[seq] = self._sent.get(seq, 0) + 1
            if first:
                self._on_first_frame(seq, now)

    async def _wait(self, deadline: float | None) -> None:
        self._changed.clear()
        if deadline is None:
            await self._changed.wait()
            return
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout_at(deadline):
                await self._changed.wait()

    async def _send_audio(self, frame: AudioFrame) -> bool:
        try:
            await self._transport.send_audio(frame)
        except TransportClosed:
            self._closed()
            return False
        return True

    async def _send_mark(self, name: str) -> None:
        try:
            await self._transport.send_mark(name)
        except TransportClosed:
            self._closed()
            return
        self._on_mark_sent(name)

    def _closed(self) -> None:
        log.debug("pacer.transport_closed")
        self.stop()
