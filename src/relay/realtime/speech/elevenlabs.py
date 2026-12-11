"""ElevenLabs multi-context streaming synthesis.

Endpoint ``wss://api.elevenlabs.io/v1/text-to-speech/{voice_id}/multi-stream-input`` with
query ``model_id``, ``output_format``, ``sync_alignment=true`` (alignment on every audio
message), ``inactivity_timeout`` (seconds, max 180) and header ``xi-api-key``.

Client messages (AsyncAPI schema of the endpoint):

* text for a context: ``{"text", "context_id"}`` (the first one creates the context);
  with ``flush_each_push`` the message also carries ``"flush": true`` -- the engine already
  chunks text at clause boundaries, and without a flush the provider would buffer until its
  ``chunk_length_schedule`` (120+ characters) is reached, adding latency;
* end of input: ``{"context_id", "text": "", "flush": true}`` then
  ``{"context_id", "close_context": true}`` (a context closed after a flush finishes
  generating before it closes);
* cancel: ``{"context_id", "close_context": true}``;
* keepalive: ``{"context_id", "text": ""}`` resets the inactivity clock for an open context;
* goodbye: ``{"close_socket": true}``.

Server messages: ``{"audio": <base64>, "alignment" | "normalizedAlignment": {chars,
charStartTimesMs, charDurationsMs}, "contextId"}`` with times relative to that audio
chunk, and ``{"isFinal": true, "contextId"}`` as the last message of a context.

The socket inactivity timeout applies to the whole connection. Open contexts are kept
alive with keepalives while the engine waits for more text (tool calls, slow model
turns); between utterances no context exists to keep alive, so an idle socket may be
closed by the provider and is reopened by the next ``start()``.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import logging
from collections.abc import AsyncIterator, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from typing import Any, Literal
from urllib.parse import quote, urlencode

from relay.domain.errors import ProviderError
from relay.realtime.audio import AudioEncoding, AudioFormat, mulaw_encode
from relay.realtime.protocols import SynthesisConnection
from relay.realtime.speech._alignment import CharWordGrouper, TimedWord
from relay.realtime.speech._synthesis import SynthesisConnectionBase, SynthesisStreamBase
from relay.realtime.speech._ws import SessionSpec, WsOptions, WsSession, provider_text

PROVIDER = "elevenlabs"
log = logging.getLogger("relay.realtime.speech.elevenlabs")

_PCM_RATES = frozenset({8000, 16000, 22050, 24000, 32000, 44100, 48000})


@dataclass(frozen=True, slots=True)
class ElevenLabsOptions:
    mulaw_source: Literal["ulaw_8000", "pcm_8000"] = "ulaw_8000"
    """How 8 kHz mu-law output is obtained: requested natively (``ulaw_8000``) or as
    ``pcm_8000`` encoded to mu-law locally."""
    inactivity_timeout_s: int = 180
    keepalive_interval_s: float = 10.0
    """Keepalive cadence for open contexts waiting for more text."""
    flush_each_push: bool = True
    chunk_capacity: int = 64

    def __post_init__(self) -> None:
        if not 1 <= self.inactivity_timeout_s <= 180:
            raise ValueError("inactivity_timeout_s must be within 1-180 (ElevenLabs limits)")
        if not 0 < self.keepalive_interval_s < self.inactivity_timeout_s:
            raise ValueError("keepalive_interval_s must be positive and below the timeout")


class ElevenLabsSynthesizer:
    """``SpeechSynthesizer`` over the ElevenLabs multi-context WebSocket."""

    def __init__(
        self,
        *,
        api_key: str,
        voice_id: str,
        model_id: str = "eleven_flash_v2_5",
        base_url: str = "wss://api.elevenlabs.io",
        options: ElevenLabsOptions | None = None,
        ws_options: WsOptions | None = None,
    ) -> None:
        if not api_key or not voice_id:
            raise ValueError("api_key and voice_id are required")
        self._api_key = api_key
        self._voice_id = voice_id
        self._model_id = model_id
        self._base_url = base_url.rstrip("/")
        self._options = options or ElevenLabsOptions()
        self._ws_options = ws_options or WsOptions()

    def __repr__(self) -> str:
        return f"ElevenLabsSynthesizer(voice_id={self._voice_id!r}, model_id={self._model_id!r})"

    @property
    def name(self) -> str:
        return PROVIDER

    def output_format(self, fmt: AudioFormat) -> tuple[str, bool]:
        """Provider ``output_format`` for ``fmt`` and whether PCM must be mu-law encoded."""
        if fmt.channels != 1:
            raise ValueError("elevenlabs: only mono output is supported")
        if fmt.encoding is AudioEncoding.MULAW:
            if fmt.sample_rate != 8000:
                raise ValueError("elevenlabs: mu-law output is available only at 8000 Hz")
            if self._options.mulaw_source == "pcm_8000":
                return "pcm_8000", True
            return "ulaw_8000", False
        if fmt.sample_rate not in _PCM_RATES:
            raise ValueError(f"elevenlabs: no PCM output at {fmt.sample_rate} Hz")
        return f"pcm_{fmt.sample_rate}", False

    def stream_url(self, fmt: AudioFormat) -> str:
        output_format, _ = self.output_format(fmt)
        params = {
            "model_id": self._model_id,
            "output_format": output_format,
            "sync_alignment": "true",
            "inactivity_timeout": str(self._options.inactivity_timeout_s),
        }
        voice = quote(self._voice_id, safe="")
        return f"{self._base_url}/v1/text-to-speech/{voice}/multi-stream-input?{urlencode(params)}"

    def connect(self, fmt: AudioFormat) -> AbstractAsyncContextManager[SynthesisConnection]:
        return self._connect(fmt)

    @asynccontextmanager
    async def _connect(self, fmt: AudioFormat) -> AsyncIterator[SynthesisConnection]:
        _, transcode = self.output_format(fmt)
        spec = SessionSpec(
            provider=PROVIDER,
            url=self.stream_url(fmt),
            headers={"xi-api-key": self._api_key},
            secrets=(self._api_key,),
            options=self._ws_options,
        )
        connection = ElevenLabsConnection(fmt, spec, self._options, transcode=transcode)
        await connection.open()
        try:
            yield connection
        finally:
            await connection.aclose()


class ElevenLabsStream(SynthesisStreamBase):
    def __init__(
        self,
        connection: ElevenLabsConnection,
        utterance_id: str,
        context_id: str,
        capacity: int,
        *,
        flush_each_push: bool,
        transcode: bool,
    ) -> None:
        super().__init__(connection, utterance_id, context_id, capacity)
        self._flush_each_push = flush_each_push
        self._transcode = transcode
        self._grouper = CharWordGrouper()
        self._odd_byte = b""

    async def _send_text(self, text: str) -> None:
        payload: dict[str, object] = {"text": text, "context_id": self.context_id}
        if self._flush_each_push:
            payload["flush"] = True
        await self.send_json(payload)

    async def _send_end(self) -> None:
        await self.send_json({"context_id": self.context_id, "text": "", "flush": True})
        await self.send_json({"context_id": self.context_id, "close_context": True})

    async def _send_cancel(self) -> None:
        await self.send_json({"context_id": self.context_id, "close_context": True})

    async def send_keepalive(self) -> None:
        await self.send_json({"context_id": self.context_id, "text": ""})

    async def on_audio(self, encoded: str | None, alignment: Mapping[str, Any] | None) -> None:
        audio = b""
        if encoded:
            try:
                audio = base64.b64decode(encoded, validate=True)
            except (binascii.Error, ValueError):
                self.fail(ProviderError(PROVIDER, "audio payload is not valid base64"))
                return
        if self._transcode and audio:
            pcm = self._odd_byte + audio
            cut = len(pcm) - (len(pcm) % 2)
            self._odd_byte = pcm[cut:]
            audio = mulaw_encode(pcm[:cut])
        words: list[TimedWord] = []
        if alignment is not None:
            chars = alignment.get("chars")
            starts = alignment.get("charStartTimesMs")
            durations = alignment.get("charDurationsMs")
            if isinstance(chars, list) and isinstance(starts, list) and isinstance(durations, list):
                # Times are relative to this chunk: anchor them at the audio already
                # delivered for the utterance.
                words = self._grouper.feed(
                    [str(c) for c in chars],
                    [float(t) for t in starts],
                    [float(d) for d in durations],
                    base_ms=self.audio_ms,
                )
        await self.deliver_audio(audio, words)

    async def on_final(self) -> None:
        trailing = self._grouper.flush()
        if trailing:
            await self.deliver_words(trailing)
        await self.deliver_final()


class ElevenLabsConnection(SynthesisConnectionBase):
    provider = PROVIDER

    def __init__(
        self,
        fmt: AudioFormat,
        spec: SessionSpec,
        options: ElevenLabsOptions,
        *,
        transcode: bool,
    ) -> None:
        super().__init__(fmt, spec, chunk_capacity=options.chunk_capacity)
        self._options = options
        self._transcode = transcode

    def _new_stream(self, utterance_id: str, context_id: str) -> ElevenLabsStream:
        return ElevenLabsStream(
            self,
            utterance_id,
            context_id,
            self._chunk_capacity,
            flush_each_push=self._options.flush_each_push,
            transcode=self._transcode,
        )

    def _after_open(self, session: WsSession) -> None:
        session.spawn(self._keepalive(), "keepalive")

    async def _keepalive(self) -> None:
        loop = asyncio.get_running_loop()
        interval = self._options.keepalive_interval_s
        while True:
            await asyncio.sleep(interval / 2)
            now = loop.time()
            for stream in self.active_streams:
                if not isinstance(stream, ElevenLabsStream) or stream.input_ended:
                    continue
                if now - stream.last_sent_at >= interval:
                    try:
                        await stream.send_keepalive()
                    except ProviderError:
                        return

    async def _say_goodbye(self, session: WsSession) -> None:
        await session.send_json({"close_socket": True})

    async def _on_message(self, raw: str | bytes) -> None:
        if isinstance(raw, bytes):
            return
        try:
            message = json.loads(raw)
        except json.JSONDecodeError:
            log.warning("elevenlabs sent a non-JSON text frame")
            return
        if not isinstance(message, dict):
            return
        context_id = message.get("contextId", message.get("context_id"))
        context_id = str(context_id) if context_id is not None else None
        stream = self.route(context_id)
        error = message.get("error")
        if error:
            self._on_error(context_id, stream, error, message)
            return
        if stream is None:
            # Cancelled or finished contexts keep sending until the provider processes
            # close_context; anything else unroutable is logged.
            if not self.is_retired(context_id):
                log.debug("elevenlabs message for unknown context", extra={"context": context_id})
            return
        assert isinstance(stream, ElevenLabsStream)
        alignment = message.get("alignment") or message.get("normalizedAlignment")
        encoded = message.get("audio")
        if encoded or isinstance(alignment, dict):
            await stream.on_audio(
                encoded if isinstance(encoded, str) else None,
                alignment if isinstance(alignment, dict) else None,
            )
        # The schema names the flag isFinal; the guide's examples read is_final.
        if message.get("isFinal") or message.get("is_final"):
            await stream.on_final()

    def _on_error(
        self,
        context_id: str | None,
        stream: SynthesisStreamBase | None,
        error: object,
        message: Mapping[str, Any],
    ) -> None:
        detail = provider_text(message.get("message") or error, self._spec.secrets)
        code = message.get("code") or (error if isinstance(error, str) else None)
        failure = ProviderError(
            PROVIDER,
            detail,
            retryable=False,
            provider_code=str(code) if code is not None else None,
        )
        if stream is not None:
            stream.fail(failure)
        elif context_id is None:
            self.fail_all(failure)
        elif not self.is_retired(context_id):
            log.warning("elevenlabs error for unknown context", extra={"context": context_id})
