"""Contract between the voice session engine and the process that hosts it.

The host (API process) accepts the carrier WebSocket, opens provider connections, assembles
the initial dialogue context, and calls ``VoiceSessionRunner.run``. The engine owns every
task it starts; when ``run`` returns, nothing it started is still running. Everything the
engine learns that must be persisted is emitted as a ``SessionEvent`` to the
``SessionObserver`` (the host writes them to the conversation log and reacts to safety
events), so the engine itself has no database or workflow dependency.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Literal, Protocol

from relay.dialogue.protocols import DialogueModel, ToolExecutor
from relay.dialogue.types import Message, ToolCall, ToolEffect, ToolResult
from relay.domain.clock import Clock
from relay.policy.safety import SafetyAssessment
from relay.realtime.protocols import (
    CallInfo,
    MediaTransport,
    SpeechRecognizer,
    SpeechSynthesizer,
    StopReason,
)

# --- configuration ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class EndpointingConfig:
    """When the caller's turn is considered finished (applied by
    ``relay.realtime.session.endpointing``)."""

    mode: str = "hybrid"
    """``provider``: only the recognizer's end-of-turn signal; ``silence``: only silence
    timers on transcript activity; ``hybrid``: whichever fires first."""
    min_silence_ms: int = 450
    """Silence after the last transcript activity that ends a turn whose text looks complete
    (final, terminal punctuation)."""
    max_silence_ms: int = 1100
    """Silence after which any non-empty turn ends regardless of punctuation."""
    provider_grace_ms: int = 120
    """Wait after a provider end-of-turn for a trailing final segment before committing."""
    min_chars: int = 1


@dataclass(frozen=True, slots=True)
class BargeInConfig:
    enabled: bool = True
    min_speech_ms: int = 280
    """Caller speech must persist this long (from SpeechStarted) before it can interrupt."""
    min_words: int = 2
    """...and the interim transcript must contain this many non-backchannel words."""
    backchannels: tuple[str, ...] = (
        "uh huh",
        "uh-huh",
        "mhm",
        "mm hmm",
        "hmm",
        "yeah",
        "yes",
        "yep",
        "ok",
        "okay",
        "right",
        "sure",
        "got it",
        "i see",
        "alright",
    )
    echo_similarity: float = 0.8
    """Interim transcripts this similar to the text currently being played are treated as
    echo of our own audio and ignored."""


@dataclass(frozen=True, slots=True)
class PacingConfig:
    frame_ms: int = 20
    lead_ms: int = 160
    """Maximum audio sent ahead of the estimated carrier playout position. Bounds what
    ``clear`` must flush and how stale a playback mark can be."""
    prefill_ms: int = 60
    """Jitter buffer: audio accumulated before the first frame of an utterance is sent."""
    max_buffer_ms: int = 4000
    """Bound on synthesized-but-unsent audio; TTS reading blocks beyond it (backpressure)."""


@dataclass(frozen=True, slots=True)
class MarkConfig:
    min_interval_ms: int = 240
    """Marks are placed at TTS checkpoints at most this often; this is the granularity of
    spoken-truth reconciliation."""
    reconcile_timeout_ms: int = 1500
    """After ``clear``, how long to wait for the carrier to return outstanding marks."""


@dataclass(frozen=True, slots=True)
class ChunkingConfig:
    first_chunk_min_chars: int = 18
    min_chunk_chars: int = 40
    max_chunk_chars: int = 220


@dataclass(frozen=True, slots=True)
class SpeculationConfig:
    enabled: bool = True
    stable_ms: int = 250
    """Interim transcript unchanged for this long during caller speech starts a speculative
    LLM request; it is adopted at endpoint only if the committed text matches."""


@dataclass(frozen=True, slots=True)
class VoiceSessionConfig:
    endpointing: EndpointingConfig = field(default_factory=EndpointingConfig)
    barge_in: BargeInConfig = field(default_factory=BargeInConfig)
    pacing: PacingConfig = field(default_factory=PacingConfig)
    marks: MarkConfig = field(default_factory=MarkConfig)
    chunking: ChunkingConfig = field(default_factory=ChunkingConfig)
    speculation: SpeculationConfig = field(default_factory=SpeculationConfig)
    max_call_s: int = 1800
    max_tool_rounds: int = 4
    """Tool-use round trips allowed within one assistant response."""
    llm_max_tokens: int = 400
    llm_temperature: float | None = 0.3
    tool_drain_timeout_s: float = 10.0
    """On hangup, how long shielded side-effecting tool calls may take to finish."""


# --- session inputs ----------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SpokenGuidance:
    """Emergency guidance to speak verbatim, uninterruptibly, when a rule fires."""

    key: str
    text: str


@dataclass(frozen=True, slots=True)
class VoiceSessionContext:
    conversation_id: str
    portfolio_id: str
    party_id: str | None
    system_prompt: str
    history: tuple[Message, ...]
    """Prior conversation (possibly other channels), valid per ``validate_history``. The
    engine appends committed turns to its own copy."""
    greeting: str
    """First utterance; spoken before listening. Interruptible."""
    fallback_utterance: str
    """Spoken (uninterruptibly) before ending the call when a provider fails beyond the
    engine's single retry, e.g. "I'm having trouble on this line; we'll text you to
    continue." Comes from the host (policy/organisation wording), never generated."""
    closing_utterance: str
    """Spoken when the call reaches ``VoiceSessionConfig.max_call_s``."""
    guidance: dict[str, SpokenGuidance] = field(default_factory=dict)


SafetyEvaluator = Callable[[str], SafetyAssessment]


@dataclass(frozen=True, slots=True)
class VoiceSessionDependencies:
    transport: MediaTransport
    recognizer: SpeechRecognizer
    synthesizer: SpeechSynthesizer
    model: DialogueModel
    tools: ToolExecutor
    observer: SessionObserver
    safety: SafetyEvaluator
    clock: Clock


# --- session outputs --------------------------------------------------------------------------


class EndpointReason(StrEnum):
    PROVIDER = "provider"
    SILENCE_COMPLETE = "silence_complete"
    SILENCE_MAX = "silence_max"
    DTMF = "dtmf"


@dataclass(frozen=True, slots=True)
class CallConnected:
    call: CallInfo
    at: datetime


@dataclass(frozen=True, slots=True)
class UserTurnCommitted:
    turn_id: str
    text: str
    reason: EndpointReason
    at: datetime
    confidence: float | None = None


@dataclass(frozen=True, slots=True)
class AssistantTurnCommitted:
    turn_id: str
    generated_text: str
    heard_text: str
    """Prefix of ``generated_text`` the carrier confirmed playing (word-aligned)."""
    interrupted: bool
    at: datetime


@dataclass(frozen=True, slots=True)
class ToolStarted:
    turn_id: str
    call: ToolCall
    effect: ToolEffect
    idempotency_key: str
    at: datetime


@dataclass(frozen=True, slots=True)
class ToolFinished:
    turn_id: str
    call: ToolCall
    result: ToolResult | None
    """``None`` when a read-only call was cancelled by barge-in."""
    cancelled: bool
    at: datetime


@dataclass(frozen=True, slots=True)
class SafetyTriggered:
    turn_id: str
    assessment: SafetyAssessment
    guidance_spoken: bool
    at: datetime


@dataclass(frozen=True, slots=True)
class TurnLatency:
    """Per-turn latency, milliseconds on the loop clock. ``None`` when the stage did not
    happen (e.g. interrupted before audio)."""

    turn_id: str
    endpoint_to_first_token_ms: float | None
    endpoint_to_first_audio_ms: float | None
    first_token_to_first_audio_ms: float | None
    speculative_hit: bool


type EndCause = Literal[
    "max_duration", "synthesizer_failure", "recognizer_failure", "dialogue_failure"
]
"""Why the engine itself ended a call (the first cause wins). ``None`` when the caller or
carrier ended it."""


@dataclass(frozen=True, slots=True)
class CallDisconnected:
    reason: StopReason
    at: datetime
    detail: str = ""
    provider_failure: bool = False
    """The session ended because a speech or dialogue provider failed (the fallback line was
    spoken, or no audio was possible) rather than by the caller or carrier."""
    ended_by: EndCause | None = None
    """The engine's own reason for ending the call, if it ended it."""


type SessionEvent = (
    CallConnected
    | UserTurnCommitted
    | AssistantTurnCommitted
    | ToolStarted
    | ToolFinished
    | SafetyTriggered
    | TurnLatency
    | CallDisconnected
)


class SessionObserver(Protocol):
    async def on_event(self, event: SessionEvent) -> None:
        """Persist/react to one event. Called sequentially, in emission order, from a
        dedicated task fed by a bounded queue; slow observers apply backpressure to the
        engine's bookkeeping, never to audio pacing."""
        ...


@dataclass(frozen=True, slots=True)
class SessionReport:
    call: CallInfo | None
    stop_reason: StopReason
    turns: int
    interruptions: int
    duration_s: float
    provider_failure: bool = False
    """See ``CallDisconnected.provider_failure``."""
    ended_by: EndCause | None = None
    """See ``CallDisconnected.ended_by``."""


# --- call admission and hosting (carrier routes -> call host) -------------------------------


@dataclass(frozen=True, slots=True)
class IncomingCall:
    """A carrier's notification of a new inbound call, before media is connected."""

    carrier: str
    call_id: str
    from_number: str
    to_number: str


@dataclass(frozen=True, slots=True)
class CallAdmission:
    accepted: bool
    stream_parameters: Mapping[str, str] = field(default_factory=dict)
    """Opaque values the carrier must hand back on the media stream (Twilio ``<Parameter>``
    elements; for Telnyx, query parameters of the stream URL, which the carrier's signed
    WebSocket handshake covers). They arrive in ``CallInfo.parameters``. Must not contain
    secrets or personal data."""
    reject_message: str | None = None
    """Spoken before hanging up when ``accepted`` is false (e.g. line not configured)."""


class CallHandler(Protocol):
    """Implemented by the call host; invoked by the carrier HTTP/WebSocket routes."""

    async def admit(self, call: IncomingCall) -> CallAdmission:
        """Decide whether to connect media for a call. Must answer well within the
        carrier's webhook timeout; never raises for business reasons (returns a rejection)."""
        ...

    async def run_call(self, transport: MediaTransport) -> None:
        """Own the call until it ends. Returns after the transport is closed and every task
        started for the call has finished."""
        ...


@dataclass(frozen=True, slots=True)
class CarrierCallEnded:
    """A carrier's report, outside the media stream, that a call is over: a Twilio voice
    status callback with a final ``CallStatus``, or a Telnyx ``call.hangup`` webhook. It also
    arrives for calls whose media stream never connected, which is the case it exists for."""

    carrier: str
    call_id: str
    status: str
    """Carrier vocabulary: Twilio ``completed``/``busy``/``failed``/``no-answer``/``canceled``;
    Telnyx ``hangup_cause`` (e.g. ``normal_clearing``)."""


class CallStatusSink(Protocol):
    """Receives ``CarrierCallEnded``. Deliveries may repeat and may race the media stream;
    implementations must be idempotent and must not end a call a host is still running."""

    async def on_call_ended(self, event: CarrierCallEnded) -> None: ...


class VoiceSessionRunner(Protocol):
    async def run(
        self,
        deps: VoiceSessionDependencies,
        context: VoiceSessionContext,
        config: VoiceSessionConfig,
    ) -> SessionReport: ...
