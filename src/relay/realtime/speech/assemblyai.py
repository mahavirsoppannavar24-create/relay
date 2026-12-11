"""AssemblyAI Universal Streaming v3 recognition (``wss://streaming.assemblyai.com/v3/ws``).

Protocol (AssemblyAI "Message Sequence", "Streaming WebSocket API" and "Common session
errors and closures" pages):

* query: ``speech_model`` (required), ``encoding=pcm_mulaw|pcm_s16le``, ``sample_rate``,
  optional ``min_turn_silence`` / ``max_turn_silence`` (ms);
* header ``Authorization: <key>`` (no scheme prefix);
* client: binary audio in chunks of 20-1000 ms (``3007`` otherwise), text
  ``{"type": "ForceEndpoint"}`` and ``{"type": "Terminate"}``;
* server: ``Begin`` (once), ``SpeechStarted`` (``timestamp`` ms, before a turn's first
  ``Turn``), ``Turn`` (``turn_order``, ``end_of_turn``, ``transcript``, ``words[]`` with
  ``start``/``end`` ms and ``word_is_final``), ``Termination`` (last message), ``Error``
  (``error_code``, ``error``; the socket then closes with the same code).

Credential and quota failures are *not* HTTP errors here: the upgrade succeeds and the
server sends ``Error`` and closes with 1008. ``open()`` therefore waits for ``Begin`` before
handing the stream out, so a bad key fails at open time with a non-retryable
``ProviderError`` (except "Too many concurrent sessions", which is a per-minute rate
limit and maps to ``RateLimited``).

Turn assembly. Each ``Turn`` message supersedes the previous one for its ``turn_order``,
so ``turn_text`` is rebuilt from the message's words and ``final_chars`` is the length of
the longest prefix of words with ``word_is_final``. The first ``end_of_turn`` message for a
``turn_order`` yields ``EndOfTurn``; later messages for that turn are ignored. After
``finalize()`` the in-progress turn is absorbed (its remaining messages, including the
``ForceEndpoint`` response, are ignored) and the next ``turn_order`` starts a new turn.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlencode

from relay.domain.errors import ProviderError, ProviderTimeout, RateLimited
from relay.realtime.audio import AudioEncoding, AudioFormat
from relay.realtime.protocols import (
    EndOfTurn,
    RecognitionStream,
    SpeechStarted,
    TranscriptUpdate,
)
from relay.realtime.speech._recognition import RecognitionStreamBase, ensure_supported_input
from relay.realtime.speech._ws import (
    ConnectionEnded,
    SessionSpec,
    WsOptions,
    open_session,
    provider_text,
)

PROVIDER = "assemblyai"
log = logging.getLogger("relay.realtime.speech.assemblyai")

DEFAULT_SPEECH_MODEL = "assemblyai-stt-3-7-realtime-agent"
"""The model AssemblyAI documents for voice agents; used when none is configured."""

_ENCODINGS = {AudioEncoding.MULAW: "pcm_mulaw", AudioEncoding.PCM16LE: "pcm_s16le"}
_RATE_LIMIT_TEXT = "too many concurrent sessions"


@dataclass(frozen=True, slots=True)
class AssemblyAIOptions:
    min_turn_silence_ms: int | None = None
    max_turn_silence_ms: int | None = None
    chunk_ms: int = 100
    """Audio chunk duration; the API accepts 20-1000 ms and recommends 50-100 ms."""
    terminate_timeout_s: float = 2.0
    """After ``Terminate``, how long to wait for ``Termination`` and the close."""
    event_capacity: int = 256

    def __post_init__(self) -> None:
        if not 20 <= self.chunk_ms <= 1000:
            raise ValueError("chunk_ms must be within 20-1000 (AssemblyAI limits)")
        for name in ("min_turn_silence_ms", "max_turn_silence_ms"):
            value = getattr(self, name)
            if value is not None and value <= 0:
                raise ValueError(f"{name} must be positive")


class AssemblyAIRecognizer:
    """``SpeechRecognizer`` over AssemblyAI Universal Streaming v3."""

    def __init__(
        self,
        *,
        api_key: str,
        speech_model: str | None = None,
        base_url: str = "wss://streaming.assemblyai.com",
        options: AssemblyAIOptions | None = None,
        ws_options: WsOptions | None = None,
    ) -> None:
        if not api_key:
            raise ValueError("api_key is required")
        self._api_key = api_key
        self._speech_model = speech_model or DEFAULT_SPEECH_MODEL
        self._base_url = base_url.rstrip("/")
        self._options = options or AssemblyAIOptions()
        self._ws_options = ws_options or WsOptions()

    def __repr__(self) -> str:
        return f"AssemblyAIRecognizer(speech_model={self._speech_model!r})"

    @property
    def name(self) -> str:
        return PROVIDER

    def stream_url(self, fmt: AudioFormat) -> str:
        params = {
            "speech_model": self._speech_model,
            "encoding": _ENCODINGS[fmt.encoding],
            "sample_rate": str(fmt.sample_rate),
        }
        if self._options.min_turn_silence_ms is not None:
            params["min_turn_silence"] = str(self._options.min_turn_silence_ms)
        if self._options.max_turn_silence_ms is not None:
            params["max_turn_silence"] = str(self._options.max_turn_silence_ms)
        return f"{self._base_url}/v3/ws?{urlencode(params)}"

    def open(self, fmt: AudioFormat) -> AbstractAsyncContextManager[RecognitionStream]:
        return self._open(fmt)

    @asynccontextmanager
    async def _open(self, fmt: AudioFormat) -> AsyncIterator[RecognitionStream]:
        ensure_supported_input(PROVIDER, fmt)
        stream = AssemblyAIStream(fmt, self._options, self._speech_model)
        spec = SessionSpec(
            provider=PROVIDER,
            url=self.stream_url(fmt),
            headers={"Authorization": self._api_key},
            secrets=(self._api_key,),
            options=self._ws_options,
            classify_close=lambda ended: classify_error(ended.code, ended.reason),
        )
        async with open_session(spec, stream.on_message, stream.on_end) as session:
            stream.attach(session)
            await stream.wait_begin(self._ws_options.open_timeout_s)
            try:
                yield stream
            finally:
                await stream.close_gracefully()


def classify_error(code: int | None, text: str) -> ProviderError:
    """Map an AssemblyAI error/close code and message to a typed error."""
    detail = provider_text(text) if text else "session closed"
    message = f"{detail} (code {code})" if code is not None else detail
    provider_code = str(code) if code is not None else None
    if code == 1008:
        if _RATE_LIMIT_TEXT in text.lower():
            # A per-minute session-start limit despite the wording; retry in the next minute.
            limited = RateLimited(PROVIDER, message, retry_after_s=None)
            limited.provider_code = provider_code
            return limited
        # Invalid or disabled key, expired token, insufficient funds: retrying unchanged
        # fails the same way.
        return ProviderError(PROVIDER, message, retryable=False, provider_code=provider_code)
    if code in (3006, 3007):
        # Invalid message or audio chunk duration/rate violation: a client defect.
        return ProviderError(PROVIDER, message, retryable=False, provider_code=provider_code)
    return ProviderError(PROVIDER, message, retryable=True, provider_code=provider_code)


class AssemblyAIStream(RecognitionStreamBase):
    def __init__(self, fmt: AudioFormat, options: AssemblyAIOptions, speech_model: str) -> None:
        super().__init__(
            PROVIDER,
            fmt,
            chunk_ms=options.chunk_ms,
            min_chunk_ms=20,
            event_capacity=options.event_capacity,
        )
        self._options = options
        self._speech_model = speech_model
        self._ready = _OneShot()
        self._terminated = False
        self._current_order: int | None = None
        self._absorbed_through = -1
        self._ended_through = -1
        self.session_id: str | None = None

    # --- RecognitionStream -------------------------------------------------------------

    async def finalize(self) -> None:
        self._raise_if_unusable()
        if self._current_order is not None:
            self._absorbed_through = max(self._absorbed_through, self._current_order)
            self._current_order = None
        self._reset_update_dedupe()
        await self._send_control({"type": "ForceEndpoint"}, flush_audio=True)

    # --- lifecycle ---------------------------------------------------------------------

    async def wait_begin(self, timeout_s: float) -> None:
        if not await self._ready.wait(timeout_s):
            raise ProviderTimeout(
                PROVIDER, f"no Begin message within {timeout_s:g}s", ambiguous=False
            )
        if self._failure is not None:
            raise self._failure

    async def close_gracefully(self) -> None:
        if self._closing:
            return
        self.begin_close()
        session = self.session
        if self._failure is not None or session.ended is not None:
            return
        try:
            await self._send_control({"type": "Terminate"}, flush_audio=True)
        except ProviderError:
            return
        # The server flushes in-flight turns, sends Termination, then closes with 1000.
        # The session is billed until then, so wait (bounded) instead of dropping it.
        if not await session.wait_ended(self._options.terminate_timeout_s):
            log.warning(
                "assemblyai did not close the session in time; closing locally",
                extra={"termination_received": self._terminated, "session_id": self.session_id},
            )

    def on_end(self, ended: ConnectionEnded) -> None:
        if not self._closing:
            self.fail(classify_error(ended.code, ended.reason))
        self._ready.set()

    # --- provider messages -------------------------------------------------------------

    async def on_message(self, raw: str | bytes) -> None:
        if isinstance(raw, bytes):
            return
        try:
            message = json.loads(raw)
        except json.JSONDecodeError:
            log.warning("assemblyai sent a non-JSON text frame")
            return
        if not isinstance(message, dict):
            return
        kind = message.get("type")
        if kind == "Begin":
            self._on_begin(message)
        elif kind == "Turn":
            await self._on_turn(message)
        elif kind == "SpeechStarted":
            await self._emit(SpeechStarted(audio_ms=_int(message.get("timestamp"))))
        elif kind == "Termination":
            self._terminated = True
        elif kind == "Error":
            code = message.get("error_code")
            self.fail(
                classify_error(
                    code if isinstance(code, int) else None, str(message.get("error") or "")
                )
            )
            self._ready.set()

    def _on_begin(self, message: Mapping[str, Any]) -> None:
        session_id = message.get("id")
        self.session_id = str(session_id) if session_id is not None else None
        configuration = message.get("configuration")
        if isinstance(configuration, dict):
            applied = configuration.get("model")
            if isinstance(applied, str) and applied != self._speech_model:
                # Unknown query parameters are ignored rather than rejected; the echo is
                # the only signal that the configured model was not applied.
                log.warning(
                    "assemblyai applied a different speech model",
                    extra={"requested": self._speech_model, "applied": applied},
                )
        self._ready.set()

    async def _on_turn(self, message: Mapping[str, Any]) -> None:
        order = _int(message.get("turn_order"), default=-1)
        if order <= self._absorbed_through or order <= self._ended_through:
            return
        words = [w for w in message.get("words") or [] if isinstance(w, dict)]
        texts = [str(w.get("text") or "").strip() for w in words]
        texts_nonempty = [t for t in texts if t]
        end_of_turn = bool(message.get("end_of_turn"))
        if texts_nonempty:
            turn_text = " ".join(texts_nonempty)
            final_prefix: list[str] = []
            for word, text in zip(words, texts, strict=True):
                if not word.get("word_is_final"):
                    break
                if text:
                    final_prefix.append(text)
            final_chars = len(" ".join(final_prefix))
        else:
            turn_text = str(message.get("transcript") or "").strip()
            final_chars = 0
        if end_of_turn:
            final_chars = len(turn_text)
        if turn_text:
            self._current_order = order
        audio_start = _int(words[0].get("start")) if words else round(self._audio_ms_sent)
        audio_end = _int(words[-1].get("end")) if words else round(self._audio_ms_sent)
        confidences = [float(c) for w in words if isinstance(c := w.get("confidence"), int | float)]
        confidence = sum(confidences) / len(confidences) if confidences else None
        await self._emit_update(
            TranscriptUpdate(
                turn_text=turn_text,
                final_chars=final_chars,
                audio_start_ms=audio_start,
                audio_end_ms=audio_end,
                confidence=confidence,
            )
        )
        if end_of_turn:
            self._ended_through = order
            self._current_order = None
            self._reset_update_dedupe()
            if turn_text:
                await self._emit(
                    EndOfTurn(audio_ms=audio_end, turn_text=turn_text, confidence=confidence)
                )


class _OneShot:
    """A latch that can be awaited with a timeout."""

    def __init__(self) -> None:
        self._event = asyncio.Event()

    def set(self) -> None:
        self._event.set()

    async def wait(self, timeout_s: float) -> bool:
        try:
            async with asyncio.timeout(timeout_s):
                await self._event.wait()
        except TimeoutError:
            return False
        return True


def _int(value: object, *, default: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return default
    return round(value)
