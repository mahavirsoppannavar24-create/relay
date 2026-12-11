"""Multi-context synthesis connections shared by the TTS adapters.

One connection serves a whole call: ``connect()`` opens one provider WebSocket and each
``start(utterance_id)`` opens a provider *context* on it. Provider messages are
demultiplexed by context id into per-utterance bounded channels. When a channel is full
the socket reader waits, which stops reading the socket: backpressure reaches the
provider. Head-of-line blocking across utterances is intended (only one utterance plays at
a time); ``cancel()`` closes the cancelled utterance's channel immediately, which releases
a reader blocked on it.

Cancellation contract: after ``cancel()`` returns, ``chunks()`` yields nothing more. The
local channel is closed (undelivered chunks discarded) before ``cancel`` returns; the
provider-side cancel message is sent by a session-owned task so barge-in never waits on the
network, and anything the provider still sends for that context is dropped by the
demultiplexer (cancelled context ids are remembered).

Reconnection: providers close idle sockets (ElevenLabs ``inactivity_timeout``). An idle
close is not a failure of any utterance, so ``start()`` reopens the socket when the previous
one has ended and no utterance is active. A close while utterances are active fails exactly
those utterances with a typed ``ProviderError``.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
from abc import ABC, abstractmethod
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Coroutine, Sequence
from contextlib import AsyncExitStack
from typing import Any

from relay.domain.errors import ProviderError
from relay.realtime.audio import AudioFormat
from relay.realtime.protocols import SynthesisChunk, TextCheckpoint
from relay.realtime.speech._alignment import TimedWord, WordAligner
from relay.realtime.speech._ws import (
    Channel,
    ConnectionEnded,
    SessionSpec,
    WsSession,
    default_close_error,
    open_session,
)

log = logging.getLogger("relay.realtime.speech")

_RETIRED_CAPACITY = 256


class SynthesisStreamBase(ABC):
    """One utterance: pushed text, alignment state and the chunk channel."""

    def __init__(
        self,
        connection: SynthesisConnectionBase,
        utterance_id: str,
        context_id: str,
        capacity: int,
    ) -> None:
        self._connection = connection
        self._utterance_id = utterance_id
        self.context_id = context_id
        self._fmt = connection.fmt
        self._chunks: Channel[SynthesisChunk] = Channel(capacity)
        self._aligner = WordAligner()
        self._pending: list[TextCheckpoint] = []
        self._emitted = TextCheckpoint(audio_offset_ms=0, text_offset=0)
        self._audio_ms = 0.0
        self._input_ended = False
        self._cancelled = False
        self._terminal = False
        self._failure: ProviderError | None = None
        self.last_sent_at = asyncio.get_running_loop().time()

    # --- SynthesisStream ----------------------------------------------------------------

    @property
    def utterance_id(self) -> str:
        return self._utterance_id

    async def push_text(self, text: str) -> None:
        self._check_writable("push_text")
        if not text:
            return
        self._aligner.extend(text)
        await self._guarded_send(self._send_text(text))

    async def end_input(self) -> None:
        if self._input_ended or self._cancelled:
            return
        self._check_writable("end_input")
        self._input_ended = True
        if self._aligner.text_length == 0:
            await self.deliver_final()
            return
        await self._guarded_send(self._send_end())

    async def cancel(self) -> None:
        if self._cancelled:
            return
        self._cancelled = True
        self._chunks.close(discard=True)
        was_terminal, self._terminal = self._terminal, True
        self._connection.retire(self)
        if not was_terminal and self._aligner.text_length > 0:
            self._connection.spawn_on_session(self._send_cancel_quietly(), "cancel")

    def chunks(self) -> AsyncIterator[SynthesisChunk]:
        return self._chunks

    # --- provider-specific outbound messages ---------------------------------------------

    @abstractmethod
    async def _send_text(self, text: str) -> None: ...

    @abstractmethod
    async def _send_end(self) -> None: ...

    @abstractmethod
    async def _send_cancel(self) -> None: ...

    async def send_json(self, payload: dict[str, object]) -> None:
        await self._connection.session.send_json(payload)
        self.last_sent_at = asyncio.get_running_loop().time()

    # --- state ---------------------------------------------------------------------------

    @property
    def active(self) -> bool:
        return not self._terminal

    @property
    def input_ended(self) -> bool:
        return self._input_ended

    @property
    def audio_ms(self) -> float:
        return self._audio_ms

    def _check_writable(self, operation: str) -> None:
        if self._failure is not None:
            raise self._failure
        if self._cancelled or self._terminal:
            raise ProviderError(
                self._connection.provider,
                f"{operation} on a finished utterance ({self._utterance_id})",
                retryable=False,
            )
        if self._input_ended:
            raise ProviderError(
                self._connection.provider,
                f"{operation} after end_input ({self._utterance_id})",
                retryable=False,
            )

    async def _guarded_send(self, send: Awaitable[None]) -> None:
        try:
            await send
        except ProviderError as exc:
            self.fail(exc)
            raise

    async def _send_cancel_quietly(self) -> None:
        with contextlib.suppress(ProviderError):
            await self._send_cancel()

    # --- inbound delivery (called by the connection's reader) ------------------------------

    async def deliver_audio(self, audio: bytes, words: Sequence[TimedWord] = ()) -> None:
        if self._terminal:
            return
        self._audio_ms += self._fmt.duration_ms(len(audio))
        self._pending.extend(self._aligner.feed(words))
        ready = self._take_ready()
        if audio or ready:
            await self._chunks.put(SynthesisChunk(audio=audio, checkpoints=ready))

    async def deliver_words(self, words: Sequence[TimedWord]) -> None:
        """Timings that arrive separately from audio (Cartesia ``timestamps``)."""
        await self.deliver_audio(b"", words)

    async def deliver_final(self) -> None:
        if self._terminal:
            return
        self._terminal = True
        ready = list(self._take_ready())
        # Checkpoints beyond the audio actually received are dropped: the final checkpoint
        # below covers their text at the true end of the audio.
        self._pending.clear()
        total = self._aligner.text_length
        if self._input_ended and total > self._emitted.text_offset:
            audio = max(math.ceil(self._audio_ms), self._emitted.audio_offset_ms)
            ready.append(TextCheckpoint(audio_offset_ms=audio, text_offset=total))
        await self._chunks.put(SynthesisChunk(audio=b"", checkpoints=tuple(ready), is_last=True))
        self._chunks.close()
        self._connection.retire(self)

    def fail(self, error: ProviderError) -> None:
        if self._terminal:
            return
        self._terminal = True
        self._failure = error
        self._chunks.close(error=error)
        self._connection.retire(self)

    def _take_ready(self) -> tuple[TextCheckpoint, ...]:
        if not self._pending:
            return ()
        limit = self._audio_ms + 0.5
        ready = [cp for cp in self._pending if cp.audio_offset_ms <= limit]
        if ready:
            self._pending = self._pending[len(ready) :]
            self._emitted = ready[-1]
        return tuple(ready)


class SynthesisConnectionBase(ABC):
    """Socket lifecycle, context bookkeeping and demultiplexing for one call."""

    provider: str

    def __init__(self, fmt: AudioFormat, spec: SessionSpec, *, chunk_capacity: int) -> None:
        self.fmt = fmt
        self._spec = spec
        self._chunk_capacity = chunk_capacity
        self._streams: dict[str, SynthesisStreamBase] = {}
        self._retired: OrderedDict[str, None] = OrderedDict()
        self._used_ids: set[str] = set()
        self._session: WsSession | None = None
        self._stack: AsyncExitStack | None = None
        self._lock = asyncio.Lock()
        self._closing = False

    # --- SynthesisConnection --------------------------------------------------------------

    async def start(self, utterance_id: str) -> SynthesisStreamBase:
        async with self._lock:
            if self._closing:
                raise ProviderError(self.provider, "synthesis connection is closed")
            if self._session is None or self._session.ended is not None:
                await self._reopen()
            context_id = self._allocate(utterance_id)
            stream = self._new_stream(utterance_id, context_id)
            self.register(context_id, stream)
            return stream

    # --- lifecycle --------------------------------------------------------------------------

    @property
    def session(self) -> WsSession:
        if self._session is None:
            raise ProviderError(self.provider, "synthesis connection is not open")
        return self._session

    async def open(self) -> None:
        async with self._lock:
            await self._reopen()

    async def aclose(self) -> None:
        self._closing = True
        error = ProviderError(self.provider, "synthesis connection closed", retryable=False)
        for stream in list(self._streams.values()):
            stream.fail(error)
        session = self._session
        try:
            if session is not None and session.ended is None:
                with contextlib.suppress(ProviderError):
                    await self._say_goodbye(session)
        finally:
            if self._stack is not None:
                await self._stack.aclose()
            self._stack = None
            self._session = None

    async def _reopen(self) -> None:
        if self._stack is not None:
            await self._stack.aclose()
            self._stack = None
            self._session = None
        stack = AsyncExitStack()
        session = await stack.enter_async_context(
            open_session(self._spec, self._on_message, self._on_end)
        )
        self._stack, self._session = stack, session
        self._after_open(session)

    def spawn_on_session(self, coro: Coroutine[Any, Any, None], role: str) -> None:
        session = self._session
        if session is None or session.ended is not None or self._closing:
            coro.close()
            return
        with contextlib.suppress(RuntimeError):
            session.spawn(coro, role)

    # --- context bookkeeping ----------------------------------------------------------------

    def _allocate(self, utterance_id: str) -> str:
        context_id, generation = utterance_id, 1
        while context_id in self._used_ids:
            generation += 1
            context_id = f"{utterance_id}~{generation}"
        self._used_ids.add(context_id)
        return context_id

    def register(self, context_id: str, stream: SynthesisStreamBase) -> None:
        self._used_ids.add(context_id)
        self._streams[context_id] = stream

    def retire(self, stream: SynthesisStreamBase) -> None:
        for context_id in [c for c, s in self._streams.items() if s is stream]:
            del self._streams[context_id]
            self._retired[context_id] = None
        while len(self._retired) > _RETIRED_CAPACITY:
            self._retired.popitem(last=False)

    def route(self, context_id: str | None) -> SynthesisStreamBase | None:
        if context_id is None:
            return None
        return self._streams.get(context_id)

    def is_retired(self, context_id: str | None) -> bool:
        return context_id is not None and context_id in self._retired

    @property
    def active_streams(self) -> list[SynthesisStreamBase]:
        return list(dict.fromkeys(self._streams.values()))

    def fail_all(self, error: ProviderError) -> None:
        for stream in self.active_streams:
            stream.fail(error)

    # --- provider hooks ----------------------------------------------------------------------

    @abstractmethod
    def _new_stream(self, utterance_id: str, context_id: str) -> SynthesisStreamBase: ...

    @abstractmethod
    async def _on_message(self, raw: str | bytes) -> None: ...

    def _after_open(self, session: WsSession) -> None:  # noqa: B027 - optional hook
        """Spawn session-scoped helpers (keepalives)."""

    async def _say_goodbye(self, session: WsSession) -> None:  # noqa: B027 - optional hook
        """Provider-specific graceful close message, if any."""

    def _classify_close(self, ended: ConnectionEnded) -> ProviderError:
        if self._spec.classify_close is not None:
            return self._spec.classify_close(ended)
        return default_close_error(self.provider, ended)

    def _on_end(self, ended: ConnectionEnded) -> None:
        if self._closing:
            return
        active = self.active_streams
        if active:
            self.fail_all(self._classify_close(ended))
        else:
            log.debug(
                "idle synthesis connection closed by provider; it reopens on the next utterance",
                extra={"provider": self.provider, "code": ended.code},
            )
