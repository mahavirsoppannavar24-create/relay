"""Package-local helpers for driving ``VoiceSession`` against the scripted doubles on the
virtual-time loop (tests only)."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any

from relay.dialogue.types import (
    DialogueEvent,
    DialogueRequest,
    ToolCall,
    ToolEffect,
    ToolResult,
    ToolSpec,
    validate_history,
)
from relay.domain.clock import LoopClock
from relay.domain.enums import IssueCategory, Severity
from relay.domain.errors import ProviderError
from relay.policy.safety import SafetyAssessment
from relay.realtime.audio import AudioFormat
from relay.realtime.contracts import (
    AssistantTurnCommitted,
    SafetyEvaluator,
    SessionEvent,
    SessionReport,
    SpeculationConfig,
    SpokenGuidance,
    UserTurnCommitted,
    VoiceSessionConfig,
    VoiceSessionContext,
    VoiceSessionDependencies,
)
from relay.realtime.protocols import (
    EndOfTurn,
    RecognitionEvent,
    SpeechStarted,
    SynthesisChunk,
    SynthesisStream,
    TranscriptUpdate,
)
from relay.realtime.session import VoiceSession
from relay.realtime.session.metrics import Attributes
from tests.testkit.realtime import (
    RecordingObserver,
    RecordingToolExecutor,
    ScriptedCarrier,
    ScriptedDialogueModel,
    ScriptedRecognizer,
    ScriptedResponse,
    ScriptedSynthesizer,
    ScriptedTool,
)
from tests.testkit.virtual_time import now, run_virtual

ANCHOR = datetime(2026, 3, 2, 9, 0, tzinfo=UTC)
CONVERSATION = "conv-1"
GAS_GUIDANCE = SpokenGuidance(
    "gas", "Leave the home now, do not use switches or flames, and call the gas utility."
)

type Script = list[tuple[float, RecognitionEvent]]


def say(
    at: float,
    text: str,
    *,
    duration: float = 0.6,
    end_of_turn: bool = True,
    final: bool = True,
    speech_started: bool = True,
) -> Script:
    """A caller utterance: speech onset, word-by-word interims, a final, then (optionally)
    the provider's end-of-turn 50 ms later."""
    events: Script = []
    if speech_started:
        events.append((at, SpeechStarted(int(at * 1000))))
    parts = text.split(" ")
    step = duration / len(parts)
    for i in range(1, len(parts)):
        partial = " ".join(parts[:i])
        t = at + step * i
        events.append((t, TranscriptUpdate(partial, 0, int(at * 1000), int(t * 1000), 0.8)))
    end = at + duration
    events.append(
        (
            end,
            TranscriptUpdate(text, len(text) if final else 0, int(at * 1000), int(end * 1000), 0.9),
        )
    )
    if end_of_turn:
        events.append((end + 0.05, EndOfTurn(int((end + 0.05) * 1000), text, 0.9)))
    return events


def no_safety(text: str) -> SafetyAssessment:
    return SafetyAssessment.none()


def gas_safety(text: str) -> SafetyAssessment:
    if "gas" in text.lower():
        return SafetyAssessment(Severity.EMERGENCY, IssueCategory.GAS, (), "gas")
    return SafetyAssessment.none()


def make_context(
    *, greeting: str = "Hello.", guidance: dict[str, SpokenGuidance] | None = None
) -> VoiceSessionContext:
    return VoiceSessionContext(
        conversation_id=CONVERSATION,
        portfolio_id="portfolio-1",
        party_id="party-1",
        system_prompt="You are the maintenance line assistant.",
        history=(),
        greeting=greeting,
        fallback_utterance="Sorry, this line is not working; we will text you to continue.",
        closing_utterance="We have reached the time limit for this call. Goodbye.",
        guidance=dict(guidance or {}),
    )


def make_config(**overrides: Any) -> VoiceSessionConfig:
    base = VoiceSessionConfig(speculation=SpeculationConfig(enabled=False))
    return replace(base, **overrides)


def side_effect_tool(name: str = "create_work_order", duration_s: float = 2.0) -> ScriptedTool:
    return ScriptedTool(
        ToolSpec(name, "Create a work order.", {"type": "object"}, ToolEffect.SIDE_EFFECTING),
        duration_s,
        lambda call: ToolResult(call.call_id, "Work order WO-17 created.", data={"id": "WO-17"}),
    )


def read_only_tool(name: str = "lookup_unit", duration_s: float = 3.0) -> ScriptedTool:
    return ScriptedTool(
        ToolSpec(name, "Look up a unit.", {"type": "object"}, ToolEffect.READ_ONLY, timeout_s=10.0),
        duration_s,
        lambda call: ToolResult(call.call_id, "Unit 4B, 12 Elm Street."),
    )


class RecordingMetrics:
    def __init__(self) -> None:
        self.latencies: list[tuple[str, float, dict[str, str | bool | int]]] = []
        self.counts: dict[str, int] = {}
        self.gauges: dict[str, int] = {}

    def latency(self, name: str, value_ms: float, attributes: Attributes | None = None) -> None:
        self.latencies.append((name, value_ms, dict(attributes or {})))

    def count(self, name: str, amount: int = 1, attributes: Attributes | None = None) -> None:
        self.counts[name] = self.counts.get(name, 0) + amount

    def gauge_delta(self, name: str, delta: int, attributes: Attributes | None = None) -> None:
        self.gauges[name] = self.gauges.get(name, 0) + delta

    def values(self, name: str) -> list[float]:
        return [v for n, v, _ in self.latencies if n == name]


@dataclass
class Call:
    script: Sequence[tuple[float, RecognitionEvent]] = ()
    responses: Sequence[ScriptedResponse] | Callable[[DialogueRequest, int], ScriptedResponse] = ()
    tools: Sequence[ScriptedTool] = ()
    hangup_at_s: float | None = 8.0
    dtmf: Sequence[tuple[float, str]] = ()
    reopen_scripts: Sequence[Sequence[tuple[float, RecognitionEvent]]] = ()
    context: VoiceSessionContext = field(default_factory=make_context)
    config: VoiceSessionConfig = field(default_factory=make_config)
    safety: SafetyEvaluator = no_safety
    downlink_ms: float = 40.0
    uplink_ms: float = 40.0
    observer_delay_s: float = 0.0
    synth: ScriptedSynthesizer = field(default_factory=ScriptedSynthesizer)
    model_override: Any = None
    synth_override: Any = None

    def __post_init__(self) -> None:
        self.carrier = ScriptedCarrier(
            downlink_latency_ms=self.downlink_ms,
            uplink_latency_ms=self.uplink_ms,
            hangup_at_s=self.hangup_at_s,
            dtmf=self.dtmf,
        )
        self.recognizer = ScriptedRecognizer(self.script, reopen_scripts=self.reopen_scripts)
        self.model = ScriptedDialogueModel(self.responses)
        self.executor = RecordingToolExecutor(self.tools)
        self.observer = RecordingObserver(delay_s=self.observer_delay_s)
        self.metrics = RecordingMetrics()
        self.report: SessionReport | None = None

    def run(self) -> Call:
        async def main() -> SessionReport:
            deps = VoiceSessionDependencies(
                transport=self.carrier,
                recognizer=self.recognizer,
                synthesizer=self.synth_override or self.synth,
                model=self.model_override or self.model,
                tools=self.executor,
                observer=self.observer,
                safety=self.safety,
                clock=LoopClock(ANCHOR),
            )
            return await VoiceSession(metrics=self.metrics).run(deps, self.context, self.config)

        self.report = run_virtual(main)
        for request in self.model.requests:
            validate_history(request.messages)
        return self

    # -- convenience views

    @property
    def events(self) -> list[SessionEvent]:
        return [e for _, e in self.observer.events]

    def kinds(self) -> list[str]:
        return [type(e).__name__ for e in self.events]

    def user_turns(self) -> list[UserTurnCommitted]:
        return self.observer.of_type(UserTurnCommitted)

    def assistant_turns(self) -> list[AssistantTurnCommitted]:
        return self.observer.of_type(AssistantTurnCommitted)

    def clears(self) -> list[float]:
        return [op.at for op in self.carrier.sent if op.kind == "clear"]

    def media_after_clear(self, seq: int) -> list[float]:
        """Media frames of utterance ``seq`` handed to the carrier after the first clear."""
        index = next(i for i, op in enumerate(self.carrier.sent) if op.kind == "clear")
        return [
            op.at
            for op in self.carrier.sent[index:]
            if op.kind == "media" and op.tag is not None and op.tag[0] == seq
        ]


# --- failure-injecting doubles --------------------------------------------------------------


class FlakyDialogueModel:
    """Wraps a scripted model; fails the listed stream attempts (0-based) with a provider
    error, either before any event or after ``after_events`` events."""

    def __init__(
        self,
        inner: ScriptedDialogueModel,
        *,
        fail_attempts: Sequence[int],
        after_events: int = 0,
        retryable: bool = True,
    ) -> None:
        self.inner = inner
        self._fail = set(fail_attempts)
        self._after = after_events
        self._retryable = retryable
        self.attempts = 0

    @property
    def name(self) -> str:
        return "flaky-llm"

    @contextlib.asynccontextmanager
    async def stream(self, request: DialogueRequest) -> AsyncIterator[AsyncIterator[DialogueEvent]]:
        attempt = self.attempts
        self.attempts += 1
        if attempt in self._fail and self._after == 0:
            raise ProviderError("flaky-llm", "overloaded", status=529, retryable=self._retryable)
        async with self.inner.stream(request) as events:
            if attempt not in self._fail:
                yield events
                return

            async def failing() -> AsyncIterator[DialogueEvent]:
                delivered = 0
                async for event in events:
                    if delivered == self._after:
                        raise ProviderError("flaky-llm", "stream reset", retryable=self._retryable)
                    delivered += 1
                    yield event

            yield failing()


class FlakySynthesizer:
    """Wraps a scripted synthesizer; ``start`` raises for the listed utterance attempts and
    ``connect`` raises for the listed connection attempts (both 0-based)."""

    def __init__(
        self,
        inner: ScriptedSynthesizer,
        *,
        fail_starts: Sequence[int] = (),
        fail_connects: Sequence[int] = (),
    ) -> None:
        self.inner = inner
        self._fail_starts = set(fail_starts)
        self._fail_connects = set(fail_connects)
        self.starts = 0
        self.connects = 0

    @property
    def name(self) -> str:
        return "flaky-tts"

    @contextlib.asynccontextmanager
    async def connect(self, fmt: AudioFormat) -> AsyncIterator[_FlakyConnection]:
        attempt = self.connects
        self.connects += 1
        if attempt in self._fail_connects:
            raise ProviderError("flaky-tts", "connect refused", retryable=True)
        async with self.inner.connect(fmt) as conn:
            yield _FlakyConnection(self, conn)


class _FlakyConnection:
    def __init__(self, owner: FlakySynthesizer, conn: Any) -> None:
        self._owner = owner
        self._conn = conn

    async def start(self, utterance_id: str) -> SynthesisStream:
        attempt = self._owner.starts
        self._owner.starts += 1
        if attempt in self._owner._fail_starts:
            raise ProviderError("flaky-tts", "context rejected", retryable=True)
        stream: SynthesisStream = await self._conn.start(utterance_id)
        return stream


class TimedSynthesizer:
    """Records the loop time at which each synthesized chunk is handed to the engine."""

    def __init__(self, inner: ScriptedSynthesizer) -> None:
        self.inner = inner
        self.chunk_times: list[tuple[str, float]] = []

    @property
    def name(self) -> str:
        return "timed-tts"

    @contextlib.asynccontextmanager
    async def connect(self, fmt: AudioFormat) -> AsyncIterator[_TimedConnection]:
        async with self.inner.connect(fmt) as conn:
            yield _TimedConnection(self, conn)


class _TimedConnection:
    def __init__(self, owner: TimedSynthesizer, conn: Any) -> None:
        self._owner = owner
        self._conn = conn

    async def start(self, utterance_id: str) -> _TimedStream:
        return _TimedStream(self._owner, await self._conn.start(utterance_id))


class _TimedStream:
    def __init__(self, owner: TimedSynthesizer, inner: SynthesisStream) -> None:
        self._owner = owner
        self._inner = inner

    @property
    def utterance_id(self) -> str:
        return self._inner.utterance_id

    async def push_text(self, text: str) -> None:
        await self._inner.push_text(text)

    async def end_input(self) -> None:
        await self._inner.end_input()

    async def cancel(self) -> None:
        await self._inner.cancel()

    async def chunks(self) -> AsyncIterator[SynthesisChunk]:
        async for chunk in self._inner.chunks():
            self._owner.chunk_times.append((self.utterance_id, now()))
            yield chunk


def call_args(call: ToolCall) -> dict[str, Any]:
    return dict(call.arguments)
