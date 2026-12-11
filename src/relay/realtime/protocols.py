"""Provider seams for the full-duplex voice engine.

Every protocol that owns a network connection is opened through an async context manager:
the owner's scope guarantees the connection is closed when the scope exits, including on
cancellation. Adapters must make ``__aexit__`` bounded (close handshakes use a short
timeout and then abort) so barge-in and hangup never wait on a slow provider.

Time bases:

* *audio time* (``*_ms`` on recognition events) is milliseconds of audio sent into that
  recognition stream since it was opened. The engine maps it to loop time because it knows
  when each frame was sent.
* *utterance time* (``TextCheckpoint.audio_offset_ms``) is milliseconds of synthesized audio
  since the start of that utterance.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Protocol

from relay.domain.errors import ProviderError
from relay.realtime.audio import AudioFormat, AudioFrame

# --- Media transport (carrier) -----------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CallInfo:
    carrier: str
    """``"twilio"`` or ``"telnyx"``."""
    call_id: str
    """Carrier call identifier (Twilio CallSid, Telnyx call_control_id)."""
    stream_id: str
    """Carrier media stream identifier (Twilio streamSid, Telnyx stream_id)."""
    from_number: str | None
    to_number: str | None
    inbound_format: AudioFormat
    outbound_format: AudioFormat
    parameters: Mapping[str, str] = field(default_factory=dict)
    """Custom parameters attached at call setup (Twilio <Parameter>, Telnyx client_state);
    Relay uses them to carry its own call-session id and portfolio id from the webhook to the
    WebSocket, so the WebSocket handler never trusts query strings."""


@dataclass(frozen=True, slots=True)
class StreamStarted:
    call: CallInfo


@dataclass(frozen=True, slots=True)
class InboundAudio:
    frame: AudioFrame
    carrier_timestamp_ms: int | None = None


@dataclass(frozen=True, slots=True)
class MarkAcknowledged:
    """The carrier reached ``name`` in its playback buffer, *or* flushed it on ``clear``.

    Both carriers echo every pending mark when the buffer is cleared, and neither
    distinguishes "played" from "flushed" on the wire. The engine therefore treats any
    acknowledgement it receives after it has *sent* ``clear`` for that utterance as flushed
    (conservative: history may under-report, never over-report, what was heard).
    """

    name: str


@dataclass(frozen=True, slots=True)
class DtmfReceived:
    digit: str


class StopReason(StrEnum):
    CALLER_HANGUP = "caller_hangup"
    CARRIER_STOP = "carrier_stop"
    TRANSPORT_LOST = "transport_lost"
    LOCAL_HANGUP = "local_hangup"


@dataclass(frozen=True, slots=True)
class StreamStopped:
    reason: StopReason
    detail: str = ""


type TransportEvent = StreamStarted | InboundAudio | MarkAcknowledged | DtmfReceived | StreamStopped


class MediaTransport(Protocol):
    """Bidirectional carrier media stream for one call.

    Event contract for ``events()``: the first event is ``StreamStarted``; events are
    delivered in carrier order (adapters re-sequence if the carrier does not guarantee
    order); iteration ends after exactly one ``StreamStopped``.

    Send contract: ``send_audio``/``send_mark``/``clear`` are delivered to the carrier in
    call order. After ``StreamStopped`` or ``close()`` they raise ``TransportClosed``.
    ``hangup()`` is idempotent and ends the call, not just the stream.

    A transport is handed to its consumer only after the carrier's ``start`` message was
    received, so ``call`` is always available; ``events()`` still begins with the
    corresponding ``StreamStarted``.
    """

    @property
    def carrier(self) -> str: ...

    @property
    def call(self) -> CallInfo: ...

    def events(self) -> AsyncIterator[TransportEvent]: ...

    async def send_audio(self, frame: AudioFrame) -> None: ...

    async def send_mark(self, name: str) -> None: ...

    async def clear(self) -> None: ...

    async def hangup(self) -> None: ...

    async def close(self) -> None: ...


# --- Speech recognition -----------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SpeechStarted:
    audio_ms: int


@dataclass(frozen=True, slots=True)
class TranscriptUpdate:
    """Best current hypothesis for the caller's *current turn*.

    ``turn_text`` is cumulative for the turn (adapters for providers that finalize in
    segments, such as Deepgram, concatenate finalized segments plus the live interim);
    ``final_chars`` is the length of the prefix the provider will not revise.
    """

    turn_text: str
    final_chars: int
    audio_start_ms: int
    audio_end_ms: int
    confidence: float | None = None


@dataclass(frozen=True, slots=True)
class EndOfTurn:
    """Provider-detected end of the caller's turn. Resets turn accumulation."""

    audio_ms: int
    turn_text: str
    confidence: float | None = None


@dataclass(frozen=True, slots=True)
class RecognizerFailure:
    """The stream failed and has ended; the engine decides whether to reopen."""

    error: ProviderError


type RecognitionEvent = SpeechStarted | TranscriptUpdate | EndOfTurn | RecognizerFailure


class RecognitionStream(Protocol):
    async def send_audio(self, frame: AudioFrame) -> None:
        """Queue audio for the provider. Must not block on the network for longer than
        the adapter's internal send buffer allows; raises ``ProviderError`` if the stream
        has failed."""
        ...

    async def finalize(self) -> None:
        """Ask the provider to finalize pending audio now (Deepgram ``Finalize``,
        AssemblyAI ``ForceEndpoint``)."""
        ...

    def events(self) -> AsyncIterator[RecognitionEvent]: ...


class SpeechRecognizer(Protocol):
    @property
    def name(self) -> str: ...

    def open(self, fmt: AudioFormat) -> AbstractAsyncContextManager[RecognitionStream]: ...


# --- Speech synthesis -------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TextCheckpoint:
    """By ``audio_offset_ms`` into the utterance's audio, ``text[:text_offset]`` (of all text
    pushed for the utterance so far) has been fully voiced. Monotone in both fields."""

    audio_offset_ms: int
    text_offset: int


@dataclass(frozen=True, slots=True)
class SynthesisChunk:
    audio: bytes
    """Audio in the connection's output format; any length, not frame-aligned."""
    checkpoints: tuple[TextCheckpoint, ...] = ()
    is_last: bool = False


class SynthesisStream(Protocol):
    """One utterance (provider context) on a synthesis connection.

    Adapters must derive checkpoints from provider alignment data (character or word
    timestamps) or, if the provider has none, from flush boundaries. After ``cancel()``
    returns, ``chunks()`` yields nothing further even if the provider keeps sending audio
    for this context (late audio is dropped by the adapter).
    """

    @property
    def utterance_id(self) -> str: ...

    async def push_text(self, text: str) -> None: ...

    async def end_input(self) -> None: ...

    async def cancel(self) -> None: ...

    def chunks(self) -> AsyncIterator[SynthesisChunk]: ...


class SynthesisConnection(Protocol):
    async def start(self, utterance_id: str) -> SynthesisStream: ...


class SpeechSynthesizer(Protocol):
    @property
    def name(self) -> str: ...

    def connect(self, fmt: AudioFormat) -> AbstractAsyncContextManager[SynthesisConnection]: ...
