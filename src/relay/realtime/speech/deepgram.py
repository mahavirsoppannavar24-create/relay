"""Deepgram live streaming recognition (``wss://api.deepgram.com/v1/listen``).

Protocol (Deepgram AsyncAPI ``/v1/listen`` and the streaming feature pages):

* query: ``model``, ``language``, ``encoding``, ``sample_rate``, ``channels``,
  ``interim_results``, ``endpointing`` (ms of silence before a result is finalized with
  ``speech_final=true``), ``utterance_end_ms`` (1000-5000; requires interim results),
  ``vad_events`` (``SpeechStarted``), ``smart_format``, ``punctuate``;
* header ``Authorization: Token <key>``;
* client: binary audio, text ``{"type": "KeepAlive" | "Finalize" | "CloseStream"}``;
* server: ``Results`` (``is_final``, ``speech_final``, ``from_finalize``, ``start`` and
  ``duration`` in seconds of stream audio, ``channel.alternatives[0]``), ``SpeechStarted``
  (``timestamp``), ``UtteranceEnd`` (``last_word_end``), ``Metadata``, ``Error``.

Turn assembly. Deepgram finalizes a turn in *segments*: each ``is_final`` result fixes the
transcript for one stretch of audio and later results never revise it; interim results
describe only the stretch after the last final. ``turn_text`` is therefore the finalized
segments joined, plus the current interim as a live suffix, and ``final_chars`` is the
length of the finalized part. ``speech_final=true`` (endpointing silence) or
``UtteranceEnd`` (gap after the last finalized word; the fallback when background noise
defeats endpointing) closes the turn with ``EndOfTurn`` carrying the finalized text.

After ``finalize()`` the engine owns the boundary: the adapter records how much audio had
been sent (``boundary``), starts a new turn, and absorbs results describing audio before
the boundary. A result that straddles the boundary keeps only the words that start at or
after it (word timings are part of every result).

Keepalive: the hosted API closes a stream after about 12 s without any client frame and
after about 30 s without audio or ``KeepAlive``; a ``KeepAlive`` text frame is sent
whenever ``keepalive_after_s`` passes without audio or another client message.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlencode

from relay.domain.errors import ProviderError
from relay.realtime.audio import AudioEncoding, AudioFormat
from relay.realtime.protocols import (
    EndOfTurn,
    RecognitionStream,
    SpeechStarted,
    TranscriptUpdate,
)
from relay.realtime.speech._recognition import (
    RecognitionStreamBase,
    ensure_supported_input,
    join_text,
)
from relay.realtime.speech._ws import (
    ConnectionEnded,
    SessionSpec,
    WsOptions,
    default_close_error,
    open_session,
    provider_text,
)

PROVIDER = "deepgram"
log = logging.getLogger("relay.realtime.speech.deepgram")

_ENCODINGS = {AudioEncoding.MULAW: "mulaw", AudioEncoding.PCM16LE: "linear16"}


@dataclass(frozen=True, slots=True)
class DeepgramOptions:
    endpointing_ms: int = 300
    utterance_end_ms: int = 1000
    smart_format: bool = True
    punctuate: bool = True
    coalesce_ms: int = 40
    """Audio is sent in chunks of this duration (telephony frames are 20 ms)."""
    keepalive_after_s: float = 3.0
    """Deepgram recommends a KeepAlive every 3-5 s while no audio is sent."""
    close_drain_s: float = 1.5
    """After ``CloseStream``, how long to wait for the provider to close the socket."""
    event_capacity: int = 256

    def __post_init__(self) -> None:
        if not 1000 <= self.utterance_end_ms <= 5000:
            raise ValueError("utterance_end_ms must be within 1000-5000 (Deepgram limits)")
        if self.endpointing_ms < 10:
            raise ValueError("endpointing_ms must be at least 10")
        if self.coalesce_ms < 10:
            raise ValueError("coalesce_ms must be at least 10")
        if self.keepalive_after_s <= 0:
            raise ValueError("keepalive_after_s must be positive")


class DeepgramRecognizer:
    """``SpeechRecognizer`` over Deepgram's live streaming WebSocket."""

    def __init__(
        self,
        *,
        api_key: str,
        model: str = "nova-3",
        language: str = "en-US",
        base_url: str = "wss://api.deepgram.com",
        options: DeepgramOptions | None = None,
        ws_options: WsOptions | None = None,
    ) -> None:
        if not api_key:
            raise ValueError("api_key is required")
        self._api_key = api_key
        self._model = model
        self._language = language
        self._base_url = base_url.rstrip("/")
        self._options = options or DeepgramOptions()
        self._ws_options = ws_options or WsOptions()

    def __repr__(self) -> str:
        return f"DeepgramRecognizer(model={self._model!r}, language={self._language!r})"

    @property
    def name(self) -> str:
        return PROVIDER

    def listen_url(self, fmt: AudioFormat) -> str:
        o = self._options
        params = {
            "model": self._model,
            "language": self._language,
            "encoding": _ENCODINGS[fmt.encoding],
            "sample_rate": str(fmt.sample_rate),
            "channels": str(fmt.channels),
            "interim_results": "true",
            "endpointing": str(o.endpointing_ms),
            "utterance_end_ms": str(o.utterance_end_ms),
            "vad_events": "true",
            "smart_format": _flag(o.smart_format),
            "punctuate": _flag(o.punctuate),
        }
        return f"{self._base_url}/v1/listen?{urlencode(params)}"

    def open(self, fmt: AudioFormat) -> AbstractAsyncContextManager[RecognitionStream]:
        return self._open(fmt)

    @asynccontextmanager
    async def _open(self, fmt: AudioFormat) -> AsyncIterator[RecognitionStream]:
        ensure_supported_input(PROVIDER, fmt)
        stream = DeepgramStream(fmt, self._options)
        spec = SessionSpec(
            provider=PROVIDER,
            url=self.listen_url(fmt),
            headers={"Authorization": f"Token {self._api_key}"},
            secrets=(self._api_key,),
            options=self._ws_options,
            classify_close=_classify_close,
        )
        async with open_session(spec, stream.on_message, stream.on_end) as session:
            stream.attach(session)
            session.spawn(stream.keepalive(), "keepalive")
            try:
                yield stream
            finally:
                await stream.close_gracefully()


def _flag(value: bool) -> str:
    return "true" if value else "false"


def _classify_close(ended: ConnectionEnded) -> ProviderError:
    # Close reasons carry Deepgram's error ids (DATA-0000, NET-0000/0001/0002) and no
    # credentials; 1008 (undecodable audio) is a client bug, 1011 (timeouts) is retryable.
    return default_close_error(PROVIDER, ended)


@dataclass(slots=True)
class _Turn:
    segments: list[str] = field(default_factory=list)
    confidences: list[float] = field(default_factory=list)
    interim: str = ""
    interim_start_ms: int | None = None
    start_ms: int | None = None
    last_end_ms: int = 0

    @property
    def finalized(self) -> str:
        return join_text(*self.segments)

    @property
    def text(self) -> str:
        return join_text(self.finalized, self.interim)


class DeepgramStream(RecognitionStreamBase):
    def __init__(self, fmt: AudioFormat, options: DeepgramOptions) -> None:
        super().__init__(
            PROVIDER,
            fmt,
            chunk_ms=options.coalesce_ms,
            min_chunk_ms=0,
            event_capacity=options.event_capacity,
        )
        self._options = options
        self._turn = _Turn()
        self._boundary_ms: float | None = None

    # --- RecognitionStream -------------------------------------------------------------

    async def finalize(self) -> None:
        self._raise_if_unusable()
        if self._turn.text:
            self._boundary_ms = self._audio_ms_sent + self._fmt.duration_ms(len(self._buffer))
        self._start_new_turn()
        await self._send_control({"type": "Finalize"}, flush_audio=True)

    # --- lifecycle ---------------------------------------------------------------------

    async def keepalive(self) -> None:
        loop = asyncio.get_running_loop()
        interval = self._options.keepalive_after_s
        while True:
            idle = loop.time() - self._last_send_at
            if idle < interval:
                await asyncio.sleep(interval - idle)
                continue
            if self._failure is not None or self._closing:
                return
            try:
                await self._send_control({"type": "KeepAlive"}, flush_audio=False)
            except ProviderError:
                return

    async def close_gracefully(self) -> None:
        if self._closing:
            return
        self.begin_close()
        session = self.session
        if self._failure is not None or session.ended is not None:
            return
        try:
            await self._send_control({"type": "CloseStream"}, flush_audio=True)
        except ProviderError:
            return
        if not await session.wait_ended(self._options.close_drain_s):
            log.debug("deepgram did not close the stream after CloseStream; closing locally")

    def on_end(self, ended: ConnectionEnded) -> None:
        if not self._closing:
            self.fail(_classify_close(ended))

    # --- provider messages -------------------------------------------------------------

    async def on_message(self, raw: str | bytes) -> None:
        if isinstance(raw, bytes):
            return
        try:
            message = json.loads(raw)
        except json.JSONDecodeError:
            log.warning("deepgram sent a non-JSON text frame")
            return
        if not isinstance(message, dict):
            return
        kind = message.get("type")
        if kind == "Results":
            await self._on_results(message)
        elif kind == "SpeechStarted":
            await self._emit(SpeechStarted(audio_ms=_ms(message.get("timestamp"))))
        elif kind == "UtteranceEnd":
            await self._on_utterance_end(message)
        elif kind == "Error":
            detail = message.get("description") or message.get("message") or "provider error"
            code = message.get("variant") or message.get("code")
            self.fail(
                ProviderError(
                    PROVIDER,
                    provider_text(detail),
                    retryable=True,
                    provider_code=str(code) if code is not None else None,
                )
            )
        # Metadata (end-of-stream summary) and Configure acknowledgements carry nothing
        # the engine needs.

    async def _on_results(self, message: Mapping[str, Any]) -> None:
        alternatives = _get_list(_get_map(message.get("channel")), "alternatives")
        best = _get_map(alternatives[0]) if alternatives else {}
        transcript = str(best.get("transcript") or "").strip()
        words = [w for w in _get_list(best, "words") if isinstance(w, dict)]
        confidence = _float_or_none(best.get("confidence"))
        start_s = _float_or_none(message.get("start")) or 0.0
        duration_s = _float_or_none(message.get("duration")) or 0.0
        start_ms, end_ms = start_s * 1000.0, (start_s + duration_s) * 1000.0
        is_final = bool(message.get("is_final"))
        speech_final = bool(message.get("speech_final"))

        boundary = self._boundary_ms
        if boundary is not None:
            if end_ms <= boundary:
                return  # absorbed into the turn the engine already committed
            if start_ms < boundary:
                kept = [
                    w for w in words if (_float_or_none(w.get("start")) or 0.0) * 1000 >= boundary
                ]
                transcript = _words_text(kept)
                start_ms = _ms(kept[0].get("start")) if kept else boundary
            if is_final:
                self._boundary_ms = None

        turn = self._turn
        if transcript and turn.start_ms is None:
            turn.start_ms = round(start_ms)
        turn.last_end_ms = round(end_ms)
        if is_final:
            if transcript:
                turn.segments.append(transcript)
                if confidence is not None:
                    turn.confidences.append(confidence)
            turn.interim, turn.interim_start_ms = "", None
        else:
            turn.interim = transcript
            turn.interim_start_ms = round(start_ms) if transcript else None
        finalized = turn.finalized
        await self._emit_update(
            TranscriptUpdate(
                turn_text=turn.text,
                final_chars=len(finalized),
                audio_start_ms=turn.start_ms if turn.start_ms is not None else round(start_ms),
                audio_end_ms=round(end_ms),
                confidence=confidence,
            )
        )
        if is_final and speech_final:
            await self._end_turn(round(end_ms))

    async def _on_utterance_end(self, message: Mapping[str, Any]) -> None:
        if not self._turn.segments:
            # No finalized words since the last end of turn: the gap belongs to a turn that
            # speech_final (or finalize) already closed.
            return
        previous = self._turn
        await self._end_turn(_ms(message.get("last_word_end")))
        if previous.interim:
            # Speech after the gap is the start of the next turn.
            start = previous.interim_start_ms or previous.last_end_ms
            self._turn = _Turn(
                interim=previous.interim,
                interim_start_ms=start,
                start_ms=start,
                last_end_ms=previous.last_end_ms,
            )
            await self._emit_update(
                TranscriptUpdate(
                    turn_text=previous.interim,
                    final_chars=0,
                    audio_start_ms=start,
                    audio_end_ms=previous.last_end_ms,
                )
            )

    async def _end_turn(self, audio_ms: int) -> None:
        turn = self._turn
        text = turn.finalized
        confidence = sum(turn.confidences) / len(turn.confidences) if turn.confidences else None
        self._start_new_turn()
        if text:
            await self._emit(EndOfTurn(audio_ms=audio_ms, turn_text=text, confidence=confidence))

    def _start_new_turn(self) -> None:
        self._turn = _Turn()
        self._reset_update_dedupe()


def _words_text(words: Sequence[Mapping[str, Any]]) -> str:
    return join_text(*(str(w.get("punctuated_word") or w.get("word") or "").strip() for w in words))


def _ms(seconds: object) -> int:
    value = _float_or_none(seconds)
    return round(value * 1000) if value is not None else 0


def _float_or_none(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return float(value)


def _get_map(value: object) -> Mapping[str, Any]:
    return value if isinstance(value, dict) else {}


def _get_list(container: Mapping[str, Any], key: str) -> list[Any]:
    value = container.get(key)
    return value if isinstance(value, list) else []
