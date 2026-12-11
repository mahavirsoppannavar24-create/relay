"""Long-lived provider connections owned by the session.

``RecognizerLink`` owns the recognition stream: inbound audio is buffered in a bounded
queue (one second) that a sender task drains into the current stream, so a slow or
reconnecting recognizer never blocks the transport reader (which also carries mark echoes).
On failure the stream is reopened once; buffered audio is replayed into the new stream.

``SynthLink`` owns the single synthesis connection per call (``connect`` once, ``start`` per
utterance) and reopens it once after a failure. Utterance-level failures are reported by
the response that saw them.

Both links count failures per call: the first is absorbed by a reopen, the second makes the
provider unavailable for the rest of the call.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections import deque
from collections.abc import AsyncIterator, Callable

from relay.domain.errors import ProviderError
from relay.observability import names
from relay.realtime.audio import AudioFormat, AudioFrame
from relay.realtime.protocols import (
    RecognitionStream,
    RecognizerFailure,
    SpeechRecognizer,
    SpeechSynthesizer,
    SynthesisConnection,
    SynthesisStream,
)
from relay.realtime.session.metrics import VoiceMetrics
from relay.realtime.session.state import (
    InboxMessage,
    Recognition,
    RecognizerLost,
    RecognizerReopened,
)

log = logging.getLogger(__name__)

MAX_PROVIDER_FAILURES = 2
"""The first failure is absorbed by one reopen; the second ends the provider's use."""


class _StreamFailed(Exception):
    def __init__(self, error: ProviderError) -> None:
        super().__init__(str(error))
        self.error = error


class SynthesisUnavailable(Exception):
    """The synthesis connection failed beyond its single reopen."""


@contextlib.asynccontextmanager
async def closing_iter[T](iterator: AsyncIterator[T]) -> AsyncIterator[AsyncIterator[T]]:
    """Close an async iterator (generator) on scope exit, including on cancellation."""
    try:
        yield iterator
    finally:
        aclose = getattr(iterator, "aclose", None)
        if aclose is not None:
            await aclose()


class RecognizerLink:
    def __init__(
        self,
        recognizer: SpeechRecognizer,
        fmt: AudioFormat,
        *,
        post: Callable[[InboxMessage], None],
        metrics: VoiceMetrics,
        buffer_ms: int = 1000,
        frame_ms: int = 20,
    ) -> None:
        self._recognizer = recognizer
        self._fmt = fmt
        self._post = post
        self._metrics = metrics
        self._capacity = max(1, buffer_ms // frame_ms)
        self._frames: deque[AudioFrame] = deque()
        self._frame_ready = asyncio.Event()
        self._stream: RecognitionStream | None = None
        self.failures = 0
        self.dropped_frames = 0

    @property
    def dead(self) -> bool:
        return self.failures >= MAX_PROVIDER_FAILURES

    def feed(self, frame: AudioFrame) -> None:
        if len(self._frames) >= self._capacity:
            self._frames.popleft()
            self.dropped_frames += 1
            self._metrics.count(names.M_INBOUND_FRAMES_DROPPED)
        self._frames.append(frame)
        self._frame_ready.set()

    async def finalize(self) -> None:
        stream = self._stream
        if stream is None:
            return
        try:
            await stream.finalize()
        except ProviderError as exc:
            # The stream's own failure path reports and reopens; finalize is advisory.
            log.warning("recognizer.finalize_failed", extra={"error": str(exc)})

    async def run(self) -> None:
        while not self.dead:
            try:
                async with self._recognizer.open(self._fmt) as stream:
                    self._stream = stream
                    async with asyncio.TaskGroup() as tg:
                        tg.create_task(self._send_loop(stream), name="recognizer_sender")
                        await self._read_events(stream)
            except* (ProviderError, _StreamFailed) as group:
                self._failed(group)
            finally:
                self._stream = None
            if not self.dead:
                self._post(RecognizerReopened())
        self._post(RecognizerLost(f"{self._recognizer.name}: failed after reopen"))
        # Keep draining nothing: inbound audio is bounded by the buffer and ignored.

    def _failed(self, group: BaseExceptionGroup[ProviderError | _StreamFailed]) -> None:
        self.failures += 1
        first = group.exceptions[0]
        error = first.error if isinstance(first, _StreamFailed) else first
        self._metrics.count(
            names.M_PROVIDER_ERRORS, attributes={names.ATTR_PROVIDER: self._recognizer.name}
        )
        log.warning(
            "recognizer.failed",
            extra={
                "provider": self._recognizer.name,
                "attempt": self.failures,
                "error": str(error),
            },
        )

    async def _send_loop(self, stream: RecognitionStream) -> None:
        while True:
            while not self._frames:
                self._frame_ready.clear()
                await self._frame_ready.wait()
            frame = self._frames[0]
            await stream.send_audio(frame)
            # Removed only after a successful send, so a failed send is replayed after reopen.
            if self._frames and self._frames[0] is frame:
                self._frames.popleft()

    async def _read_events(self, stream: RecognitionStream) -> None:
        async with closing_iter(stream.events()) as events:
            async for event in events:
                if isinstance(event, RecognizerFailure):
                    raise _StreamFailed(event.error)
                self._post(Recognition(event))
        raise _StreamFailed(ProviderError(self._recognizer.name, "recognition stream ended"))


class SynthLink:
    def __init__(
        self, synthesizer: SpeechSynthesizer, fmt: AudioFormat, *, metrics: VoiceMetrics
    ) -> None:
        self._synth = synthesizer
        self._fmt = fmt
        self._metrics = metrics
        self._conn: SynthesisConnection | None = None
        self._ready = asyncio.Event()
        self._reopen = asyncio.Event()
        self._closing = False
        self.failures = 0

    @property
    def name(self) -> str:
        return self._synth.name

    @property
    def dead(self) -> bool:
        return self.failures >= MAX_PROVIDER_FAILURES

    async def run(self) -> None:
        while not self.dead and not self._closing:
            try:
                async with self._synth.connect(self._fmt) as conn:
                    self._conn = conn
                    self._ready.set()
                    self._reopen.clear()
                    await self._reopen.wait()
            except ProviderError as exc:
                self._record_failure(str(exc))
            finally:
                self._conn = None
                self._ready.clear()
        self._ready.set()  # wake waiters so they observe the final state

    def report_failure(self, detail: str) -> None:
        """A response saw this connection fail; reopen it (or give up after the reopen)."""
        self._record_failure(detail)
        self._reopen.set()

    def close(self) -> None:
        self._closing = True
        self._reopen.set()

    def _record_failure(self, detail: str) -> None:
        self.failures += 1
        self._metrics.count(
            names.M_PROVIDER_ERRORS, attributes={names.ATTR_PROVIDER: self._synth.name}
        )
        log.warning(
            "synthesizer.failed",
            extra={"provider": self._synth.name, "attempt": self.failures, "error": detail},
        )

    async def start(self, utterance_id: str) -> SynthesisStream:
        while True:
            if self.dead or self._closing:
                raise SynthesisUnavailable(f"{self._synth.name}: synthesis unavailable")
            conn = self._conn
            if conn is not None:
                return await conn.start(utterance_id)
            self._ready.clear()
            await self._ready.wait()
