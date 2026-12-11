"""Cartesia streaming synthesis over the TTS WebSocket (``wss://api.cartesia.ai/tts/websocket``).

Handshake: header ``X-API-Key``; the API version is the required ``cartesia_version``
query parameter of the WebSocket endpoint.

Client messages (``/tts/websocket`` AsyncAPI): generation requests
``{model_id, transcript, voice: {id}, output_format: {container: "raw", encoding,
sample_rate}, context_id, continue, add_timestamps, use_normalized_timestamps,
max_buffer_delay_ms}``; every request on a context repeats the same fields except
``transcript`` and ``continue``. ``continue: true`` keeps the context open for more
transcript; an empty transcript with ``continue: false`` ends it. ``{context_id,
cancel: true}`` stops generation that has not started (in-progress generation continues,
so late audio is dropped locally). ``max_buffer_delay_ms`` is 0 by default because the
engine already chunks text at clause boundaries ("custom buffering").

Server messages carry ``context_id`` and ``type``: ``chunk`` (base64 ``data``),
``timestamps`` (``word_timestamps: {words, start, end}`` in seconds), ``flush_done``,
``done``, ``error``; ``done: true`` on any of them marks the end of the context.

Context expiry. A context expires one second after its last audio output, and input on an
expired context is not supported. When the model pauses mid-utterance (a tool call, a slow
turn) for longer than that, the stream *rolls over* to a fresh provider context
(``<utterance>.<n>``) for the remaining text: the previous context is ended
(``continue: false``) and its output is delivered before any output of the new one, so
audio order and text offsets stay continuous. A context that was ended this way completes
on ``done``, on ``error`` (it may already have expired), or after ``settle_s`` without any
message from it.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import logging
from collections import deque
from collections.abc import AsyncIterator, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlencode

from relay.domain.errors import ProviderError, RateLimited
from relay.realtime.audio import AudioEncoding, AudioFormat
from relay.realtime.protocols import SynthesisConnection
from relay.realtime.speech._alignment import TimedWord
from relay.realtime.speech._synthesis import SynthesisConnectionBase, SynthesisStreamBase
from relay.realtime.speech._ws import SessionSpec, WsOptions, provider_text

PROVIDER = "cartesia"
log = logging.getLogger("relay.realtime.speech.cartesia")

_SAMPLE_RATES = frozenset({8000, 16000, 22050, 24000, 44100, 48000})
_ENCODINGS = {AudioEncoding.MULAW: "pcm_mulaw", AudioEncoding.PCM16LE: "pcm_s16le"}
_MAX_BUFFERED_MESSAGES = 4096


@dataclass(frozen=True, slots=True)
class CartesiaOptions:
    language: str | None = None
    max_buffer_delay_ms: int = 0
    rollover_idle_s: float = 0.75
    """Idle time after a context's last audio beyond which new text goes to a new context
    (the provider expires contexts one second after their last audio)."""
    settle_s: float = 1.5
    """How long an ended context may stay silent before it is considered complete."""
    chunk_capacity: int = 64

    def __post_init__(self) -> None:
        if not 0 <= self.max_buffer_delay_ms <= 5000:
            raise ValueError("max_buffer_delay_ms must be within 0-5000 (Cartesia limits)")
        if self.rollover_idle_s <= 0 or self.settle_s <= 0:
            raise ValueError("rollover_idle_s and settle_s must be positive")


class CartesiaSynthesizer:
    """``SpeechSynthesizer`` over Cartesia's TTS WebSocket with contexts."""

    def __init__(
        self,
        *,
        api_key: str,
        voice_id: str,
        model_id: str = "sonic-3",
        api_version: str = "2026-08-14",
        base_url: str = "wss://api.cartesia.ai",
        options: CartesiaOptions | None = None,
        ws_options: WsOptions | None = None,
    ) -> None:
        if not api_key or not voice_id:
            raise ValueError("api_key and voice_id are required")
        self._api_key = api_key
        self._voice_id = voice_id
        self._model_id = model_id
        self._api_version = api_version
        self._base_url = base_url.rstrip("/")
        self._options = options or CartesiaOptions()
        self._ws_options = ws_options or WsOptions()

    def __repr__(self) -> str:
        return f"CartesiaSynthesizer(voice_id={self._voice_id!r}, model_id={self._model_id!r})"

    @property
    def name(self) -> str:
        return PROVIDER

    def stream_url(self) -> str:
        return (
            f"{self._base_url}/tts/websocket?{urlencode({'cartesia_version': self._api_version})}"
        )

    def generation_fields(self, fmt: AudioFormat) -> dict[str, object]:
        """Fields repeated verbatim on every generation request of a context."""
        if fmt.channels != 1:
            raise ValueError("cartesia: only mono output is supported")
        if fmt.sample_rate not in _SAMPLE_RATES:
            raise ValueError(f"cartesia: no output at {fmt.sample_rate} Hz")
        fields: dict[str, object] = {
            "model_id": self._model_id,
            "voice": {"id": self._voice_id},
            "output_format": {
                "container": "raw",
                "encoding": _ENCODINGS[fmt.encoding],
                "sample_rate": fmt.sample_rate,
            },
            "add_timestamps": True,
            "use_normalized_timestamps": False,
            "max_buffer_delay_ms": self._options.max_buffer_delay_ms,
        }
        if self._options.language is not None:
            fields["language"] = self._options.language
        return fields

    def connect(self, fmt: AudioFormat) -> AbstractAsyncContextManager[SynthesisConnection]:
        return self._connect(fmt)

    @asynccontextmanager
    async def _connect(self, fmt: AudioFormat) -> AsyncIterator[SynthesisConnection]:
        fields = self.generation_fields(fmt)
        spec = SessionSpec(
            provider=PROVIDER,
            url=self.stream_url(),
            headers={"X-API-Key": self._api_key},
            secrets=(self._api_key,),
            options=self._ws_options,
        )
        connection = CartesiaConnection(fmt, spec, self._options, fields)
        await connection.open()
        try:
            yield connection
        finally:
            await connection.aclose()


@dataclass(slots=True)
class _Segment:
    """One provider context carrying part of an utterance."""

    context_id: str
    buffered: deque[Mapping[str, Any]] = field(default_factory=deque)
    base_ms: float | None = None
    had_audio: bool = False
    last_audio_at: float | None = None
    last_message_at: float | None = None
    ended_at: float | None = None
    """When ``continue: false`` was sent; the segment may then settle."""
    done: bool = False


def _error_from(message: Mapping[str, Any]) -> ProviderError:
    title = message.get("title")
    detail = message.get("message") or title or "provider error"
    status = message.get("status_code")
    status = status if isinstance(status, int) else None
    code = message.get("error_code")
    text = provider_text(detail)
    if status == 429:
        return RateLimited(PROVIDER, text, retry_after_s=None)
    return ProviderError(
        PROVIDER,
        text,
        status=status,
        retryable=status is not None and status >= 500,
        provider_code=str(code) if code is not None else None,
    )


class CartesiaStream(SynthesisStreamBase):
    def __init__(
        self,
        connection: CartesiaConnection,
        utterance_id: str,
        context_id: str,
        capacity: int,
    ) -> None:
        super().__init__(connection, utterance_id, context_id, capacity)
        self._cartesia = connection
        self._segments: list[_Segment] = [_Segment(context_id)]
        self._head = 0
        self._deliver_lock = asyncio.Lock()

    @property
    def _tail(self) -> _Segment:
        return self._segments[-1]

    def _request(self, segment: _Segment, transcript: str, *, more: bool) -> dict[str, object]:
        return {
            **self._cartesia.fields,
            "transcript": transcript,
            "context_id": segment.context_id,
            "continue": more,
        }

    async def _send_text(self, text: str) -> None:
        loop = asyncio.get_running_loop()
        tail = self._tail
        idle = (
            tail.last_audio_at is not None
            and loop.time() - tail.last_audio_at > self._cartesia.options.rollover_idle_s
        )
        if tail.done or idle:
            await self._roll_over()
        await self.send_json(self._request(self._tail, text, more=True))

    async def _roll_over(self) -> None:
        old = self._tail
        new = _Segment(f"{self.context_id}.{len(self._segments)}")
        self._segments.append(new)
        self._cartesia.register(new.context_id, self)
        if not old.done:
            await self._end_segment(old)
        log.info(
            "cartesia context idle; continuing utterance on a new context",
            extra={"utterance": self.utterance_id, "context": new.context_id},
        )

    async def _send_end(self) -> None:
        tail = self._tail
        if tail.done:
            # The provider already finished (or expired) the last context.
            async with self._deliver_lock:
                await self._advance()
            return
        await self._end_segment(tail)

    async def _end_segment(self, segment: _Segment) -> None:
        segment.ended_at = asyncio.get_running_loop().time()
        await self.send_json(self._request(segment, "", more=False))
        self._cartesia.spawn_on_session(self._settle(segment), "settle")

    async def _send_cancel(self) -> None:
        for segment in self._segments:
            if not segment.done:
                await self.send_json({"context_id": segment.context_id, "cancel": True})

    async def _settle(self, segment: _Segment) -> None:
        loop = asyncio.get_running_loop()
        settle = self._cartesia.options.settle_s
        while not segment.done and self.active:
            quiet_since = max(segment.ended_at or 0.0, segment.last_message_at or 0.0)
            remaining = quiet_since + settle - loop.time()
            if remaining > 0:
                await asyncio.sleep(remaining)
                continue
            async with self._deliver_lock:
                if not segment.done:
                    log.info(
                        "cartesia context ended without done; treating it as complete",
                        extra={"context": segment.context_id},
                    )
                    segment.done = True
                    await self._advance()
            return

    async def on_provider_message(self, context_id: str, message: Mapping[str, Any]) -> None:
        segment = next((s for s in self._segments if s.context_id == context_id), None)
        if segment is None or segment.done:
            return
        now = asyncio.get_running_loop().time()
        segment.last_message_at = now
        if message.get("type") == "chunk":
            segment.had_audio = True
            segment.last_audio_at = now
        async with self._deliver_lock:
            if segment is not self._segments[self._head]:
                if len(segment.buffered) >= _MAX_BUFFERED_MESSAGES:
                    self.fail(ProviderError(PROVIDER, "too much output buffered behind a context"))
                    return
                segment.buffered.append(message)
                return
            await self._process(segment, message)
            await self._advance()

    async def _process(self, segment: _Segment, message: Mapping[str, Any]) -> None:
        if segment.base_ms is None:
            segment.base_ms = self.audio_ms
        kind = message.get("type")
        if kind == "chunk":
            data = message.get("data")
            if isinstance(data, str) and data:
                try:
                    audio = base64.b64decode(data, validate=True)
                except (binascii.Error, ValueError):
                    self.fail(ProviderError(PROVIDER, "audio payload is not valid base64"))
                    return
                await self.deliver_audio(audio)
        elif kind == "timestamps":
            words = _timed_words(message.get("word_timestamps"), segment.base_ms)
            if words:
                await self.deliver_words(words)
        elif kind == "error":
            if segment.ended_at is not None and segment.had_audio:
                # Ending a context that already expired: its output is complete.
                log.info(
                    "cartesia rejected ending an expired context",
                    extra={"context": segment.context_id},
                )
                segment.done = True
                return
            self.fail(_error_from(message))
            return
        if message.get("done") is True:
            segment.done = True

    async def _advance(self) -> None:
        """Move past finished segments, replaying output buffered behind them."""
        while self.active:
            head = self._segments[self._head]
            if not head.done:
                return
            if self._head == len(self._segments) - 1:
                if self.input_ended:
                    await self.deliver_final()
                return
            self._head += 1
            nxt = self._segments[self._head]
            while nxt.buffered and self.active and not nxt.done:
                await self._process(nxt, nxt.buffered.popleft())
            nxt.buffered.clear()


def _timed_words(raw: object, base_ms: float | None) -> list[TimedWord]:
    if not isinstance(raw, dict):
        return []
    words, ends = raw.get("words"), raw.get("end")
    if not isinstance(words, list) or not isinstance(ends, list):
        return []
    base = base_ms or 0.0
    return [
        TimedWord(str(word), base + float(end) * 1000.0)
        for word, end in zip(words, ends, strict=False)
        if isinstance(end, int | float) and not isinstance(end, bool)
    ]


class CartesiaConnection(SynthesisConnectionBase):
    provider = PROVIDER

    def __init__(
        self,
        fmt: AudioFormat,
        spec: SessionSpec,
        options: CartesiaOptions,
        fields: dict[str, object],
    ) -> None:
        super().__init__(fmt, spec, chunk_capacity=options.chunk_capacity)
        self.options = options
        self.fields = fields

    def _new_stream(self, utterance_id: str, context_id: str) -> CartesiaStream:
        return CartesiaStream(self, utterance_id, context_id, self._chunk_capacity)

    async def _on_message(self, raw: str | bytes) -> None:
        if isinstance(raw, bytes):
            return
        try:
            message = json.loads(raw)
        except json.JSONDecodeError:
            log.warning("cartesia sent a non-JSON text frame")
            return
        if not isinstance(message, dict):
            return
        context_id = message.get("context_id")
        context_id = str(context_id) if context_id is not None else None
        stream = self.route(context_id)
        if stream is None:
            if context_id is None and message.get("type") == "error":
                self.fail_all(_error_from(message))
            elif not self.is_retired(context_id):
                log.debug("cartesia message for unknown context", extra={"context": context_id})
            return
        assert isinstance(stream, CartesiaStream)
        assert context_id is not None
        await stream.on_provider_message(context_id, message)
