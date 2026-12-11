"""State shared by the streaming recognizer adapters.

A recognition stream has three moving parts: the caller's audio going out (coalesced into
provider-friendly chunk sizes, serialized with control messages so ``Finalize`` /
``ForceEndpoint`` never overtakes audio sent before it), provider messages coming in
(mapped to ``RecognitionEvent`` by the adapter), and a terminal state. The terminal state is
reached exactly once: either the consumer's scope exits (no event is emitted) or the stream
fails, in which case ``RecognizerFailure`` is the last event and ``send_audio`` raises the
same ``ProviderError`` from then on.

Turn boundaries after ``finalize()``: the engine calls ``finalize()`` when *it* commits a
turn (silence timer, DTMF, or right after a provider ``EndOfTurn``). From that moment the
adapter starts a new turn: provider results that belong to audio sent before the call
are absorbed into the committed turn and are not re-emitted, so the next
``TranscriptUpdate.turn_text`` never carries text the engine already committed. Each
adapter documents how it recognises such results.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

from relay.domain.errors import ProviderError
from relay.realtime.audio import AudioEncoding, AudioFormat, AudioFrame
from relay.realtime.protocols import RecognitionEvent, RecognizerFailure, TranscriptUpdate
from relay.realtime.speech._ws import Channel, WsSession


def ensure_supported_input(provider: str, fmt: AudioFormat) -> None:
    if fmt.channels != 1:
        raise ValueError(f"{provider}: only mono audio is supported, got {fmt.channels} channels")
    if fmt.encoding not in (AudioEncoding.MULAW, AudioEncoding.PCM16LE):
        raise ValueError(f"{provider}: unsupported encoding {fmt.encoding}")


class RecognitionStreamBase:
    """Audio path, event channel and failure state for one recognition session."""

    def __init__(
        self,
        provider: str,
        fmt: AudioFormat,
        *,
        chunk_ms: int,
        min_chunk_ms: int,
        event_capacity: int,
    ) -> None:
        self._provider = provider
        self._fmt = fmt
        self._chunk_bytes = fmt.bytes_for_ms(chunk_ms)
        self._min_chunk_bytes = fmt.bytes_for_ms(min_chunk_ms)
        self._buffer = bytearray()
        self._audio_lock = asyncio.Lock()
        self._events: Channel[RecognitionEvent] = Channel(event_capacity)
        self._session: WsSession | None = None
        self._failure: ProviderError | None = None
        self._closing = False
        self._audio_ms_sent = 0.0
        self._last_send_at = asyncio.get_running_loop().time()
        self._last_update: tuple[str, int] | None = None

    # --- consumer API (RecognitionStream) ----------------------------------------------

    async def send_audio(self, frame: AudioFrame) -> None:
        if frame.format != self._fmt:
            raise ValueError(
                f"{self._provider}: frame format {frame.format} does not match the stream "
                f"format {self._fmt}"
            )
        self._raise_if_unusable()
        async with self._audio_lock:
            self._buffer.extend(frame.data)
            if len(self._buffer) >= self._chunk_bytes:
                await self._flush_audio_locked()

    def events(self) -> AsyncIterator[RecognitionEvent]:
        return self._events

    # --- adapter helpers ---------------------------------------------------------------

    @property
    def session(self) -> WsSession:
        assert self._session is not None, "stream used before the session was attached"
        return self._session

    def attach(self, session: WsSession) -> None:
        self._session = session

    def _raise_if_unusable(self) -> None:
        if self._failure is not None:
            raise self._failure
        if self._closing:
            raise ProviderError(self._provider, "recognition stream is closed", retryable=False)

    async def _flush_audio_locked(self) -> None:
        """Send buffered audio. Caller holds ``_audio_lock``."""
        if not self._buffer:
            return
        if len(self._buffer) < self._min_chunk_bytes:
            # Providers with a minimum chunk duration reject short frames; pad with silence.
            # Audio time advances by the padding, at most ``min_chunk_ms``.
            missing = self._min_chunk_bytes - len(self._buffer)
            self._buffer.extend(bytes([self._fmt.silence_byte]) * missing)
        data = bytes(self._buffer)
        self._buffer.clear()
        try:
            await self.session.send_bytes(data)
        except ProviderError as exc:
            self.fail(exc)
            raise
        self._audio_ms_sent += self._fmt.duration_ms(len(data))
        self._last_send_at = asyncio.get_running_loop().time()

    async def _send_control(self, payload: dict[str, object], *, flush_audio: bool) -> None:
        """Send a control message after (optionally) flushing buffered audio, in order.

        Also used by the closing sequence, so it checks only for failure, not for closing.
        """
        if self._failure is not None:
            raise self._failure
        async with self._audio_lock:
            if flush_audio:
                await self._flush_audio_locked()
            try:
                await self.session.send_json(payload)
            except ProviderError as exc:
                self.fail(exc)
                raise
            self._last_send_at = asyncio.get_running_loop().time()

    async def _emit(self, event: RecognitionEvent) -> None:
        await self._events.put(event)

    async def _emit_update(self, update: TranscriptUpdate) -> None:
        """Emit a TranscriptUpdate only when the hypothesis actually changed."""
        key = (update.turn_text, update.final_chars)
        if key == self._last_update:
            return
        if not update.turn_text and not (self._last_update and self._last_update[0]):
            return
        self._last_update = key
        await self._emit(update)

    def _reset_update_dedupe(self) -> None:
        self._last_update = None

    def fail(self, error: ProviderError) -> None:
        """Enter the terminal failed state (idempotent; ignored while closing)."""
        if self._failure is not None or self._closing:
            return
        self._failure = error
        self._events.close(final=RecognizerFailure(error))

    def begin_close(self) -> None:
        """The consumer's scope is exiting: drop undelivered events, stop accepting audio."""
        self._closing = True
        self._events.close(discard=True)


def join_text(*parts: str) -> str:
    return " ".join(part for part in parts if part)
