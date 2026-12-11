"""Voice pipeline benchmark: orchestration overhead under SIMULATED provider latency.

What this measures
    The real ``relay.realtime.session.VoiceSession`` runs N concurrent calls of M turns each on
    the REAL asyncio event loop (wall-clock time, not the virtual-time loop used by the
    deterministic test suite). Every external dependency is a simulation double from
    ``tests/testkit`` whose delays are drawn from configurable lognormal distributions:

    * speech recognizer: delay from the end of the caller's speech to the end-of-turn signal
    * dialogue model: time to first token and time between tokens
    * speech synthesizer: delay to first audio and synthesis rate (multiple of real time)
    * carrier: one-way network latency, drawn per call and direction

What the numbers mean
    Provider delays here are inputs chosen by the operator of the benchmark, not measurements
    of any provider. The results therefore say how much time the engine itself adds on top of
    the providers it waits for, at the chosen load, on the machine that ran the benchmark.
    They are not production latencies and must never be quoted as such. Everything printed
    or written by this module is labelled as a simulation.

Metrics per turn (milliseconds)
    endpoint_to_first_audio   engine-measured: from the committed end of the caller's turn to
                              the first audio frame handed to the carrier (the engine's own
                              ``TurnLatency``).
    simulated_provider_delay  the part of that interval the simulation doubles account for:
                              model first token plus the inter-token delays until the clause
                              chunker releases the first chunk, plus the synthesizer's
                              first-audio delay and the time to synthesize the first audio
                              chunk. Computed from the sampled values, using the engine's own
                              clause chunker to find the first chunk.
    engine_overhead           endpoint_to_first_audio minus simulated_provider_delay. It
                              includes the engine's own work and also the timer lateness of
                              the simulated sleeps themselves, which grows with event-loop
                              load; the event-loop lag histogram is reported next to it.
    speech_end_to_first_audio the caller's perceived gap, excluding the downlink to the phone.

Also reported: process CPU time per turn (this includes the cost of running the simulation
doubles, which are cheap but not free), and pacing quality of the outbound audio frames
(how late frames leave relative to the pacer's own schedule, and how many times the carrier
buffer ran dry mid-utterance).

Run from the repository root:  uv run python -m bench.pipeline_bench --help
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import math
import platform
import random
import resource
import statistics
import sys
import time
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from tests.testkit.realtime import (
    RecordingObserver,
    RecordingToolExecutor,
    ScriptedCarrier,
    ScriptedDialogueModel,
    ScriptedRecognizer,
    ScriptedResponse,
    ScriptedSynthesizer,
    UtteranceRecord,
    _SynthesisConnection,
    _SynthesisStream,
)

from relay.dialogue.types import (
    DialogueEvent,
    DialogueRequest,
    ResponseComplete,
    StopReason,
    TextDelta,
    Usage,
)
from relay.domain.clock import LoopClock
from relay.policy.loader import load_policy_file
from relay.policy.safety import SafetyAssessment, evaluate_safety
from relay.realtime.audio import FRAME_MS, AudioFormat
from relay.realtime.contracts import (
    ChunkingConfig,
    EndpointingConfig,
    SpeculationConfig,
    TurnLatency,
    UserTurnCommitted,
    VoiceSessionConfig,
    VoiceSessionContext,
    VoiceSessionDependencies,
)
from relay.realtime.protocols import (
    EndOfTurn,
    RecognitionEvent,
    SpeechStarted,
    TranscriptUpdate,
)
from relay.realtime.session import VoiceSession
from relay.realtime.session.chunker import ClauseChunker
from relay.realtime.session.metrics import Attributes

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUT_DIR = Path(__file__).resolve().parent / "results"
EXAMPLE_POLICY = REPO_ROOT / "examples" / "policy" / "portfolio.example.yaml"

SIMULATION_NOTICE = (
    "SIMULATION RESULTS. Provider latencies are sampled from the configured lognormal "
    "distributions and are inputs, not measurements of any real provider. These figures "
    "describe orchestration overhead on the machine that ran the benchmark; they are not "
    "production latency."
)

CALLER_LINES = (
    "The kitchen faucet in unit {n} has been dripping all day.",
    "My dishwasher in apartment {n} stopped draining this morning.",
    "A light fixture in the hallway of unit {n} keeps flickering.",
    "The bathroom fan in unit {n} makes a loud rattling noise.",
)

# Each reply has a clause boundary after the first eighteen characters, as spoken replies
# normally do, so the chunker can release a first chunk before the reply is complete.
ASSISTANT_REPLIES = (
    "Thanks for letting me know, I have logged the problem and a technician will contact you soon.",
    "Understood, thank you for explaining that, can you tell me if the problem is getting worse?",
    "Okay, I have added that to your request, and you will get a text message shortly.",
    "Got it, I will pass this to the maintenance team, and keep you updated by text.",
)

GREETING = "Hello."
FRAME_S = FRAME_MS / 1000.0
TIMING_EPSILON_S = 1e-4


# --- distributions ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Lognormal:
    """Lognormal distribution given by its median and the standard deviation of the log
    (``sigma``; 0 means constant). The median is in the unit of the quantity it describes."""

    median: float
    sigma: float

    def __post_init__(self) -> None:
        if not (self.median > 0 and math.isfinite(self.median)):
            raise ValueError("median must be a positive finite number")
        if not (self.sigma >= 0 and math.isfinite(self.sigma)):
            raise ValueError("sigma must be a non-negative finite number")

    def sample(self, rng: random.Random) -> float:
        if self.sigma == 0:
            return self.median
        return rng.lognormvariate(math.log(self.median), self.sigma)

    @classmethod
    def parse(cls, text: str) -> Lognormal:
        try:
            median, _, sigma = text.partition(":")
            return cls(float(median), float(sigma) if sigma else 0.0)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(
                f"expected MEDIAN[:SIGMA] (positive median, non-negative sigma), got {text!r}"
            ) from exc

    def __str__(self) -> str:
        return f"{self.median:g}:{self.sigma:g}"


@dataclass(frozen=True)
class LatencyProfile:
    """Simulated provider latency inputs. Times in milliseconds except ``tts_rate``."""

    stt_end_of_turn_ms: Lognormal
    llm_first_token_ms: Lognormal
    llm_inter_token_ms: Lognormal
    tts_first_audio_ms: Lognormal
    tts_rate: Lognormal
    """Audio produced per second of wall time, as a multiple of real time."""
    carrier_one_way_ms: Lognormal


# Placeholder inputs of plausible magnitude. They are not measurements of any provider.
DEFAULT_PROFILE = LatencyProfile(
    stt_end_of_turn_ms=Lognormal(280, 0.35),
    llm_first_token_ms=Lognormal(450, 0.40),
    llm_inter_token_ms=Lognormal(25, 0.30),
    tts_first_audio_ms=Lognormal(220, 0.35),
    tts_rate=Lognormal(4.0, 0.25),
    carrier_one_way_ms=Lognormal(35, 0.30),
)


# --- configuration and plans -----------------------------------------------------------------


@dataclass(frozen=True)
class BenchConfig:
    sessions: int = 10
    turns: int = 3
    seed: int = 1
    profile: LatencyProfile = DEFAULT_PROFILE
    endpointing_mode: str = "provider"
    speculation: bool = False
    caller_ms_per_word: float = 300.0
    speech_ms_per_char: int = 60
    """Duration of synthesized speech per character (a speaking-rate input)."""
    tts_chunk_ms: int = 100
    turn_gap_s: float = 1.0
    """Silence between the end of the assistant's reply and the caller's next turn."""
    first_turn_delay_s: float = 1.5
    ramp_s: float = 1.0
    """Session starts are spread uniformly over this window."""
    out_dir: Path = DEFAULT_OUT_DIR
    label: str = ""
    write_files: bool = True
    include_turns: bool = False

    def validate(self) -> None:
        problems: list[str] = []
        if self.sessions < 1 or self.turns < 1:
            problems.append("sessions and turns must be at least 1")
        if self.endpointing_mode not in ("provider", "silence", "hybrid"):
            problems.append("endpointing mode must be provider, silence or hybrid")
        if self.speech_ms_per_char < 1 or self.tts_chunk_ms % FRAME_MS:
            problems.append("speech_ms_per_char must be positive; tts_chunk_ms a multiple of 20")
        if min(self.turn_gap_s, self.first_turn_delay_s, self.ramp_s, self.caller_ms_per_word) < 0:
            problems.append("durations must not be negative")
        if problems:
            raise ValueError("; ".join(problems))


@dataclass(frozen=True)
class TurnPlan:
    """Everything sampled for one caller turn, fixed before the session starts so that the
    nominal (simulated) delays are known exactly."""

    index: int
    user_text: str
    speech_start_s: float
    speech_s: float
    eot_delay_s: float
    expected_endpoint_s: float
    """Offset (from recognizer open) at which the endpointing configuration should commit."""
    reply_text: str
    llm_first_token_s: float
    llm_inter_token_s: tuple[float, ...]
    """One delay per additional word, then the delay before the completion event."""
    tts_first_audio_s: float
    tts_rate: float
    nominal_provider_s: float
    """Critical-path delay after the endpoint that the simulation doubles account for."""
    reply_audio_s: float

    @property
    def speech_end_s(self) -> float:
        return self.speech_start_s + self.speech_s


@dataclass(frozen=True)
class SessionPlan:
    index: int
    start_delay_s: float
    uplink_s: float
    downlink_s: float
    greeting_tts: tuple[float, float]
    """(first_audio_s, rate) of the greeting utterance."""
    turns: tuple[TurnPlan, ...]
    hangup_at_s: float


def first_chunk_text(
    deltas: Sequence[str], completion_index: int, chunking: ChunkingConfig
) -> tuple[str, int]:
    """Replays the engine's clause chunker: returns the first chunk and the index of the delta
    after which it is released (``completion_index`` when only the final flush releases it)."""
    chunker = ClauseChunker(chunking)
    for i, delta in enumerate(deltas):
        released = chunker.push(delta)
        if released:
            return released[0], i
    rest = chunker.flush()
    return rest or "", completion_index


def plan_session(cfg: BenchConfig, index: int, chunking: ChunkingConfig) -> SessionPlan:
    rng = random.Random(f"{cfg.seed}:{index}")  # noqa: S311 - simulation sampling, not security
    profile = cfg.profile
    start_delay = cfg.ramp_s * index / cfg.sessions
    uplink = profile.carrier_one_way_ms.sample(rng) / 1000.0
    downlink = profile.carrier_one_way_ms.sample(rng) / 1000.0
    greeting_tts = (profile.tts_first_audio_ms.sample(rng) / 1000.0, profile.tts_rate.sample(rng))
    grace_s = EndpointingConfig().provider_grace_ms / 1000.0
    min_silence_s = EndpointingConfig().min_silence_ms / 1000.0
    chunk_frames = cfg.tts_chunk_ms // FRAME_MS

    cursor = cfg.first_turn_delay_s
    turns: list[TurnPlan] = []
    for t in range(cfg.turns):
        user_text = CALLER_LINES[(index + t) % len(CALLER_LINES)].format(n=index * 1000 + t)
        reply = ASSISTANT_REPLIES[(index * 7 + t) % len(ASSISTANT_REPLIES)]
        speech_s = max(0.4, len(user_text.split()) * cfg.caller_ms_per_word / 1000.0)
        eot_s = profile.stt_end_of_turn_ms.sample(rng) / 1000.0
        words = reply.split(" ")
        first_token = profile.llm_first_token_ms.sample(rng) / 1000.0
        inter = tuple(profile.llm_inter_token_ms.sample(rng) / 1000.0 for _ in range(len(words)))
        deltas = [words[0], *(" " + w for w in words[1:])]
        chunk, released_at = first_chunk_text(deltas, len(deltas), chunking)
        llm_s = first_token + sum(inter[:released_at])
        first_audio = profile.tts_first_audio_ms.sample(rng) / 1000.0
        rate = profile.tts_rate.sample(rng)
        avail_ms = len(chunk) * cfg.speech_ms_per_char
        whole_reply = released_at >= len(deltas)
        frames = math.ceil(avail_ms / FRAME_MS) if whole_reply else avail_ms // FRAME_MS
        n_first = max(1, min(chunk_frames, frames))
        tts_s = first_audio + n_first * FRAME_S / rate
        nominal = llm_s + tts_s
        speech_start = cursor
        speech_end = speech_start + speech_s
        eot_at = speech_end + eot_s
        expected = {
            "provider": eot_at + grace_s,
            "silence": speech_end + min_silence_s,
            "hybrid": min(eot_at + grace_s, speech_end + min_silence_s),
        }[cfg.endpointing_mode]
        reply_audio = len(reply) * cfg.speech_ms_per_char / 1000.0
        turns.append(
            TurnPlan(
                index=t,
                user_text=user_text,
                speech_start_s=speech_start,
                speech_s=speech_s,
                eot_delay_s=eot_s,
                expected_endpoint_s=expected,
                reply_text=reply,
                llm_first_token_s=first_token,
                llm_inter_token_s=inter,
                tts_first_audio_s=first_audio,
                tts_rate=rate,
                nominal_provider_s=nominal,
                reply_audio_s=reply_audio,
            )
        )
        # Next caller turn starts after the reply has been heard in full plus a pause. The
        # margin covers carrier latency and scheduling slack so the caller never talks over
        # the reply (which would be a barge-in and change what is being measured).
        playout_end = expected + nominal + reply_audio + uplink + downlink
        cursor = playout_end + cfg.turn_gap_s
    last = turns[-1]
    hangup = (
        last.expected_endpoint_s
        + last.nominal_provider_s
        + last.reply_audio_s
        + uplink
        + downlink
        + 1.0
    )
    return SessionPlan(index, start_delay, uplink, downlink, greeting_tts, tuple(turns), hangup)


# --- simulation doubles (tests.testkit based) ------------------------------------------------


def caller_script(plan: TurnPlan) -> list[tuple[float, RecognitionEvent]]:
    """SIMULATION: the recognizer's output for one caller turn."""
    words = plan.user_text.split(" ")
    start_ms = int(plan.speech_start_s * 1000)
    events: list[tuple[float, RecognitionEvent]] = [(plan.speech_start_s, SpeechStarted(start_ms))]
    step = plan.speech_s / len(words)
    for i in range(1, len(words)):
        at = plan.speech_start_s + step * i
        events.append((at, TranscriptUpdate(" ".join(words[:i]), 0, start_ms, int(at * 1000), 0.8)))
    end = plan.speech_end_s
    events.append(
        (end, TranscriptUpdate(plan.user_text, len(plan.user_text), start_ms, int(end * 1000), 0.9))
    )
    eot_at = end + plan.eot_delay_s
    events.append((eot_at, EndOfTurn(int(eot_at * 1000), plan.user_text, 0.9)))
    return events


def scripted_reply(plan: TurnPlan) -> ScriptedResponse:
    """SIMULATION: a streamed reply with sampled first-token and inter-token delays."""
    words = plan.reply_text.split(" ")
    steps: list[tuple[float, DialogueEvent]] = [(plan.llm_first_token_s, TextDelta(words[0]))]
    for word, delay in zip(words[1:], plan.llm_inter_token_s, strict=False):
        steps.append((delay, TextDelta(" " + word)))
    steps.append(
        (plan.llm_inter_token_s[-1], ResponseComplete(StopReason.END_TURN, Usage(10, len(words))))
    )
    return ScriptedResponse(tuple(steps))


class SimulatedSynthesizer(ScriptedSynthesizer):
    """SIMULATION: ``ScriptedSynthesizer`` whose first-audio delay and synthesis rate are set
    per utterance from the plan instead of being constant for the whole call."""

    def __init__(
        self, timings: Sequence[tuple[float, float]], *, ms_per_char: int, chunk_ms: int
    ) -> None:
        super().__init__(ms_per_char=ms_per_char, chunk_ms=chunk_ms)
        if not timings:
            raise ValueError("at least one utterance timing is required")
        self._timings = list(timings)
        self._ms_per_char = ms_per_char
        self._chunk_ms = chunk_ms

    def timing_view(self, seq: int) -> ScriptedSynthesizer:
        first_audio_s, rate = self._timings[min(seq, len(self._timings) - 1)]
        return ScriptedSynthesizer(
            ms_per_char=self._ms_per_char,
            first_audio_ms=first_audio_s * 1000.0,
            chunk_ms=self._chunk_ms,
            realtime_factor=rate,
        )

    @contextlib.asynccontextmanager
    async def connect(self, fmt: AudioFormat) -> AsyncIterator[_SimulatedConnection]:
        self.connections_opened += 1
        try:
            yield _SimulatedConnection(self)
        finally:
            self.connections_closed += 1


class _SimulatedConnection(_SynthesisConnection):
    def __init__(self, synth: SimulatedSynthesizer) -> None:
        super().__init__(synth)
        self._sim = synth

    async def start(self, utterance_id: str) -> _SynthesisStream:
        seq = len(self._sim.utterances)
        record = UtteranceRecord(utterance_id, seq, asyncio.get_running_loop().time())
        self._sim.utterances.append(record)
        return _SynthesisStream(self._sim.timing_view(seq), record)


class BenchMetrics:
    """``VoiceMetrics`` sink aggregating the engine's own histograms across all sessions."""

    def __init__(self) -> None:
        self.latencies: dict[str, list[float]] = {}
        self.counts: dict[str, int] = {}

    def latency(self, name: str, value_ms: float, attributes: Attributes | None = None) -> None:
        self.latencies.setdefault(name, []).append(value_ms)

    def count(self, name: str, amount: int = 1, attributes: Attributes | None = None) -> None:
        self.counts[name] = self.counts.get(name, 0) + amount

    def gauge_delta(self, name: str, delta: int, attributes: Attributes | None = None) -> None:
        return None


# --- statistics ------------------------------------------------------------------------------


def percentile(sorted_values: Sequence[float], q: float) -> float:
    """Linear-interpolated percentile of an ascending sequence (``q`` in [0, 100])."""
    if not sorted_values:
        raise ValueError("percentile of an empty sequence")
    if len(sorted_values) == 1:
        return sorted_values[0]
    rank = (len(sorted_values) - 1) * q / 100.0
    lo = math.floor(rank)
    hi = math.ceil(rank)
    return sorted_values[lo] + (sorted_values[hi] - sorted_values[lo]) * (rank - lo)


def summarize(values: Sequence[float]) -> dict[str, float | int] | None:
    if not values:
        return None
    s = sorted(values)
    return {
        "n": len(s),
        "min": round(s[0], 3),
        "mean": round(statistics.fmean(s), 3),
        "p50": round(percentile(s, 50), 3),
        "p90": round(percentile(s, 90), 3),
        "p95": round(percentile(s, 95), 3),
        "p99": round(percentile(s, 99), 3),
        "max": round(s[-1], 3),
    }


@dataclass
class PacingStats:
    lateness_ms: list[float] = field(default_factory=list)
    interval_deviation_ms: list[float] = field(default_factory=list)
    frames: int = 0
    utterance_starts: int = 0
    stalls: int = 0
    """Times the carrier's buffer ran dry in the middle of an utterance."""


def analyze_pacing(
    media: Sequence[tuple[float, int | None]], *, lead_ms: float, frame_ms: float = FRAME_MS
) -> PacingStats:
    """Pacing quality of outbound frames from ``(send_time_s, utterance_seq)`` pairs.

    The pacer sends frame ``n`` of a run no earlier than ``base + n * frame - lead`` and
    re-bases when the carrier would have played everything already (``base + n * frame``
    has passed). Lateness is the send time minus that due time, for frames beyond the initial
    lead burst. A re-base inside one utterance is a stall (underrun); a re-base at an
    utterance boundary is just the next utterance starting.
    """
    stats = PacingStats()
    frame_s = frame_ms / 1000.0
    lead_s = lead_ms / 1000.0
    burst = round(lead_ms / frame_ms)
    anchor: float | None = None
    n = 0
    prev_t: float | None = None
    prev_seq: int | None = None
    for t, seq in media:
        stats.frames += 1
        if anchor is None or t > anchor + n * frame_s + TIMING_EPSILON_S:
            if anchor is not None:
                if seq == prev_seq:
                    stats.stalls += 1
                else:
                    stats.utterance_starts += 1
            else:
                stats.utterance_starts += 1
            anchor, n = t, 0
        elif n >= burst and prev_t is not None:
            stats.interval_deviation_ms.append(abs((t - prev_t) - frame_s) * 1000.0)
        if n >= burst:
            stats.lateness_ms.append((t - (anchor + n * frame_s - lead_s)) * 1000.0)
        n += 1
        prev_t, prev_seq = t, seq
    return stats


# --- running ---------------------------------------------------------------------------------


@dataclass
class TurnMeasure:
    session: int
    turn: int
    endpoint_to_first_token_ms: float | None
    endpoint_to_first_audio_ms: float | None
    simulated_provider_ms: float
    engine_overhead_ms: float | None
    speech_end_to_endpoint_ms: float
    endpoint_overhead_ms: float
    """Endpointing commit time minus the time the endpointing configuration prescribes."""
    speech_end_to_first_audio_ms: float | None
    speculative_hit: bool


@dataclass
class SessionOutcome:
    index: int
    error: str | None = None
    stop_reason: str = ""
    turns_committed: int = 0
    interruptions: int = 0
    duration_s: float = 0.0
    measures: list[TurnMeasure] = field(default_factory=list)
    pacing: PacingStats = field(default_factory=PacingStats)
    utterances: int = 0


def safety_evaluator() -> Callable[[str], SafetyAssessment]:
    policy = load_policy_file(EXAMPLE_POLICY)

    def evaluate(text: str) -> SafetyAssessment:
        return evaluate_safety(text, policy.safety, local_date=date.today())

    return evaluate


async def run_session(
    cfg: BenchConfig,
    plan: SessionPlan,
    config: VoiceSessionConfig,
    metrics: BenchMetrics,
    safety: Callable[[str], SafetyAssessment],
) -> SessionOutcome:
    outcome = SessionOutcome(plan.index)
    await asyncio.sleep(plan.start_delay_s)
    loop = asyncio.get_running_loop()
    script = [event for turn in plan.turns for event in caller_script(turn)]
    by_text = {turn.user_text: turn for turn in plan.turns}

    def respond(request: DialogueRequest, call_index: int) -> ScriptedResponse:
        last = request.messages[-1].text
        turn = by_text.get(last)
        if turn is None:
            # A speculative request carries stable interim text: a word prefix of the turn
            # the caller is still speaking. It is answered like that turn; the engine adopts
            # it only if the committed text equals it, and aborts it otherwise.
            turn = next((t for t in plan.turns if t.user_text.startswith(last)), None)
        if turn is None:
            raise AssertionError(f"no simulated reply planned for caller text {last!r}")
        return scripted_reply(turn)

    carrier = ScriptedCarrier(
        downlink_latency_ms=plan.downlink_s * 1000.0,
        uplink_latency_ms=plan.uplink_s * 1000.0,
        hangup_at_s=plan.hangup_at_s,
    )
    recognizer = ScriptedRecognizer(script)
    synth = SimulatedSynthesizer(
        [plan.greeting_tts, *((t.tts_first_audio_s, t.tts_rate) for t in plan.turns)],
        ms_per_char=cfg.speech_ms_per_char,
        chunk_ms=cfg.tts_chunk_ms,
    )
    model = ScriptedDialogueModel(respond)
    observer = RecordingObserver()
    anchor_wall = datetime.now(UTC)
    clock = LoopClock(anchor_wall)
    anchor_loop = loop.time()
    deps = VoiceSessionDependencies(
        transport=carrier,
        recognizer=recognizer,
        synthesizer=synth,
        model=model,
        tools=RecordingToolExecutor([]),
        observer=observer,
        safety=safety,
        clock=clock,
    )
    context = VoiceSessionContext(
        conversation_id=f"bench-{plan.index}",
        portfolio_id="bench",
        party_id=None,
        system_prompt="Simulation of the maintenance line assistant.",
        history=(),
        greeting=GREETING,
        fallback_utterance="Sorry, this line is not working.",
        closing_utterance="Goodbye.",
    )
    try:
        report = await VoiceSession(metrics=metrics).run(deps, context, config)
    except Exception as exc:
        outcome.error = f"{type(exc).__name__}: {exc}"
        return outcome
    outcome.stop_reason = report.stop_reason.value
    outcome.turns_committed = report.turns
    outcome.interruptions = report.interruptions
    outcome.duration_s = report.duration_s
    outcome.utterances = len(synth.utterances)

    opened_at = recognizer.streams[0].opened_at
    committed = {e.turn_id: e for e in observer.of_type(UserTurnCommitted)}
    for latency in observer.of_type(TurnLatency):
        commit = committed.get(latency.turn_id)
        turn = by_text.get(commit.text) if commit else None
        if commit is None or turn is None:
            continue
        endpoint_at = anchor_loop + (commit.at - anchor_wall).total_seconds()
        speech_end_to_endpoint = (endpoint_at - (opened_at + turn.speech_end_s)) * 1000.0
        endpoint_overhead = ((endpoint_at - opened_at) - turn.expected_endpoint_s) * 1000.0
        to_audio = latency.endpoint_to_first_audio_ms
        nominal = turn.nominal_provider_s * 1000.0
        outcome.measures.append(
            TurnMeasure(
                session=plan.index,
                turn=turn.index,
                endpoint_to_first_token_ms=latency.endpoint_to_first_token_ms,
                endpoint_to_first_audio_ms=to_audio,
                simulated_provider_ms=nominal,
                engine_overhead_ms=None if to_audio is None else to_audio - nominal,
                speech_end_to_endpoint_ms=speech_end_to_endpoint,
                endpoint_overhead_ms=endpoint_overhead,
                speech_end_to_first_audio_ms=(
                    None if to_audio is None else speech_end_to_endpoint + to_audio
                ),
                speculative_hit=latency.speculative_hit,
            )
        )
    media = [(op.at, op.tag[0] if op.tag else None) for op in carrier.sent if op.kind == "media"]
    outcome.pacing = analyze_pacing(media, lead_ms=config.pacing.lead_ms)
    return outcome


async def monitor_loop_lag(samples: list[float], interval_s: float = 0.01) -> None:
    """Event-loop scheduling lateness: how long a 10 ms sleep overshoots."""
    loop = asyncio.get_running_loop()
    while True:
        started = loop.time()
        await asyncio.sleep(interval_s)
        samples.append((loop.time() - started - interval_s) * 1000.0)


def peak_rss_mb() -> float:
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / (1024 * 1024) if sys.platform == "darwin" else peak / 1024


def engine_config(cfg: BenchConfig) -> VoiceSessionConfig:
    return VoiceSessionConfig(
        endpointing=EndpointingConfig(mode=cfg.endpointing_mode),
        speculation=SpeculationConfig(enabled=cfg.speculation),
    )


async def run_benchmark(cfg: BenchConfig) -> dict[str, Any]:
    cfg.validate()
    config = engine_config(cfg)
    plans = [plan_session(cfg, i, config.chunking) for i in range(cfg.sessions)]
    metrics = BenchMetrics()
    safety = safety_evaluator()
    lag: list[float] = []
    outcomes: list[SessionOutcome] = []
    loop = asyncio.get_running_loop()

    cpu_before = time.process_time()
    wall_before = time.perf_counter()
    started_wall = datetime.now(UTC)
    lag_task = loop.create_task(monitor_loop_lag(lag), name="loop-lag-monitor")
    try:
        async with asyncio.TaskGroup() as tg:
            tasks = [
                tg.create_task(
                    run_session(cfg, plan, config, metrics, safety), name=f"session-{plan.index}"
                )
                for plan in plans
            ]
        outcomes = [t.result() for t in tasks]
    finally:
        lag_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await lag_task
    wall_s = time.perf_counter() - wall_before
    cpu_s = time.process_time() - cpu_before
    return build_result(cfg, config, outcomes, metrics, lag, wall_s, cpu_s, started_wall)


# --- reporting -------------------------------------------------------------------------------


def build_result(
    cfg: BenchConfig,
    config: VoiceSessionConfig,
    outcomes: Sequence[SessionOutcome],
    metrics: BenchMetrics,
    lag: Sequence[float],
    wall_s: float,
    cpu_s: float,
    started: datetime,
) -> dict[str, Any]:
    measures = [m for o in outcomes for m in o.measures]
    non_spec = [m for m in measures if not m.speculative_hit]
    pacing = PacingStats()
    for o in outcomes:
        pacing.lateness_ms += o.pacing.lateness_ms
        pacing.interval_deviation_ms += o.pacing.interval_deviation_ms
        pacing.frames += o.pacing.frames
        pacing.utterance_starts += o.pacing.utterance_starts
        pacing.stalls += o.pacing.stalls
    planned = cfg.sessions * cfg.turns
    failed = [o for o in outcomes if o.error]

    def collect(attr: str, rows: Sequence[TurnMeasure]) -> list[float]:
        return [v for r in rows if (v := getattr(r, attr)) is not None]

    result: dict[str, Any] = {
        "simulation": True,
        "notice": SIMULATION_NOTICE,
        "generated_at": started.isoformat(timespec="seconds"),
        "environment": {
            "python": platform.python_version(),
            "platform": platform.platform(),
            "logical_cpus": __import__("os").cpu_count(),
            "event_loop": type(asyncio.get_running_loop()).__name__,
            "clock": "real (wall-clock) asyncio loop",
        },
        "parameters": {
            "sessions": cfg.sessions,
            "turns_per_session": cfg.turns,
            "seed": cfg.seed,
            "endpointing_mode": cfg.endpointing_mode,
            "speculation": cfg.speculation,
            "caller_ms_per_word": cfg.caller_ms_per_word,
            "speech_ms_per_char": cfg.speech_ms_per_char,
            "tts_chunk_ms": cfg.tts_chunk_ms,
            "turn_gap_s": cfg.turn_gap_s,
            "ramp_s": cfg.ramp_s,
            "simulated_latency_distributions": {
                "stt_end_of_turn_ms": str(cfg.profile.stt_end_of_turn_ms),
                "llm_first_token_ms": str(cfg.profile.llm_first_token_ms),
                "llm_inter_token_ms": str(cfg.profile.llm_inter_token_ms),
                "tts_first_audio_ms": str(cfg.profile.tts_first_audio_ms),
                "tts_rate_x_realtime": str(cfg.profile.tts_rate),
                "carrier_one_way_ms": str(cfg.profile.carrier_one_way_ms),
                "format": "lognormal MEDIAN:SIGMA (sigma is the standard deviation of ln x)",
            },
            "engine": {
                "pacing_lead_ms": config.pacing.lead_ms,
                "pacing_prefill_ms": config.pacing.prefill_ms,
                "provider_grace_ms": config.endpointing.provider_grace_ms,
            },
        },
        "totals": {
            "turns_planned": planned,
            "turns_measured": len(measures),
            "turns_speculative_hit": len(measures) - len(non_spec),
            "wall_s": round(wall_s, 3),
            "process_cpu_s": round(cpu_s, 3),
            "cpu_ms_per_turn": round(cpu_s * 1000.0 / max(1, len(measures)), 3),
            "cpu_utilisation_of_one_core": round(cpu_s / wall_s, 4) if wall_s else None,
            "peak_rss_mb": round(peak_rss_mb(), 1),
        },
        "latency_ms": {
            "endpoint_to_first_token": summarize(collect("endpoint_to_first_token_ms", non_spec)),
            "endpoint_to_first_audio": summarize(collect("endpoint_to_first_audio_ms", non_spec)),
            "simulated_provider_delay": summarize(
                [
                    m.simulated_provider_ms
                    for m in non_spec
                    if m.endpoint_to_first_audio_ms is not None
                ]
            ),
            "engine_overhead": summarize(collect("engine_overhead_ms", non_spec)),
            "speech_end_to_endpoint": summarize(collect("speech_end_to_endpoint_ms", measures)),
            "endpoint_overhead": summarize(collect("endpoint_overhead_ms", measures)),
            "speech_end_to_first_audio": summarize(
                collect("speech_end_to_first_audio_ms", non_spec)
            ),
        },
        "pacing": {
            "frames_sent": pacing.frames,
            "utterance_starts": pacing.utterance_starts,
            "mid_utterance_stalls": pacing.stalls,
            "send_lateness_ms": summarize(pacing.lateness_ms),
            "send_interval_deviation_ms": summarize(pacing.interval_deviation_ms),
        },
        "event_loop_lag_ms": summarize(lag),
        "engine_histograms_ms": {
            name: summarize(values) for name, values in sorted(metrics.latencies.items())
        },
        "integrity": {
            "sessions_failed": len(failed),
            "session_errors": [f"session {o.index}: {o.error}" for o in failed],
            "unplanned_interruptions": sum(o.interruptions for o in outcomes),
            "sessions_with_unexpected_utterance_count": sum(
                1 for o in outcomes if not o.error and o.utterances != cfg.turns + 1
            ),
            "stop_reasons": _count(o.stop_reason for o in outcomes if not o.error),
        },
    }
    if cfg.include_turns:
        result["turns"] = [asdict(m) for m in measures]
    return result


def _count(items: Any) -> dict[str, int]:
    out: dict[str, int] = {}
    for item in items:
        out[item] = out.get(item, 0) + 1
    return out


def _row(name: str, stats: dict[str, float | int] | None) -> str:
    if stats is None:
        return f"| {name} | 0 | - | - | - | - | - | - |"
    return (
        f"| {name} | {stats['n']} | {stats['mean']:.1f} | {stats['p50']:.1f} | "
        f"{stats['p90']:.1f} | {stats['p95']:.1f} | {stats['p99']:.1f} | {stats['max']:.1f} |"
    )


def render_markdown(result: dict[str, Any]) -> str:
    p = result["parameters"]
    t = result["totals"]
    lat = result["latency_ms"]
    pac = result["pacing"]
    integ = result["integrity"]
    dist = p["simulated_latency_distributions"]
    env = result["environment"]
    header = (
        "| metric (ms) | n | mean | p50 | p90 | p95 | p99 | max |\n"
        "|---|---:|---:|---:|---:|---:|---:|---:|"
    )
    lines = [
        "# Voice pipeline benchmark (SIMULATION)",
        "",
        f"> {result['notice']}",
        "",
        f"Generated {result['generated_at']} on {env['platform']}, Python {env['python']}, "
        f"{env['logical_cpus']} logical CPUs, event loop `{env['event_loop']}` ({env['clock']}).",
        "",
        "## Parameters",
        "",
        f"- {p['sessions']} concurrent sessions x {p['turns_per_session']} turns, "
        f"seed {p['seed']}, endpointing `{p['endpointing_mode']}`, "
        f"speculation {'on' if p['speculation'] else 'off'}",
        "- Simulated provider latency inputs (lognormal, median:sigma): "
        f"STT end-of-turn {dist['stt_end_of_turn_ms']} ms; "
        f"LLM first token {dist['llm_first_token_ms']} ms, "
        f"inter-token {dist['llm_inter_token_ms']} ms; "
        f"TTS first audio {dist['tts_first_audio_ms']} ms, "
        f"rate {dist['tts_rate_x_realtime']}x real time; "
        f"carrier one-way {dist['carrier_one_way_ms']} ms",
        "",
        "## Latency per turn",
        "",
        header,
        _row("endpoint to first token (engine-measured)", lat["endpoint_to_first_token"]),
        _row("endpoint to first audio (engine-measured)", lat["endpoint_to_first_audio"]),
        _row("simulated provider delay on that path (input)", lat["simulated_provider_delay"]),
        _row("**engine overhead** (difference)", lat["engine_overhead"]),
        _row("speech end to endpoint", lat["speech_end_to_endpoint"]),
        _row("endpointing deviation from configured rule", lat["endpoint_overhead"]),
        _row("speech end to first audio sent", lat["speech_end_to_first_audio"]),
        "",
        "Engine overhead is measured minus simulated, so it also contains the timer lateness "
        "of the simulated sleeps; see the event-loop lag row. Turns whose reply was started "
        f"speculatively ({t['turns_speculative_hit']}) are excluded from the overhead rows "
        "because their provider delay overlaps the caller's speech.",
        "",
        "## Load and pacing",
        "",
        header,
        _row("event-loop lag (10 ms probe)", result["event_loop_lag_ms"]),
        _row("outbound frame send lateness", pac["send_lateness_ms"]),
        _row("outbound frame interval deviation", pac["send_interval_deviation_ms"]),
        "",
        f"- {pac['frames_sent']} frames sent, {pac['utterance_starts']} utterance starts, "
        f"{pac['mid_utterance_stalls']} mid-utterance stalls (carrier buffer ran dry)",
        f"- Wall time {t['wall_s']} s, process CPU {t['process_cpu_s']} s "
        f"({t['cpu_ms_per_turn']} ms CPU per turn including the simulation doubles; "
        f"{t['cpu_utilisation_of_one_core']} of one core), peak RSS {t['peak_rss_mb']} MB",
        "",
        "## Integrity",
        "",
        f"- Turns measured {t['turns_measured']} of {t['turns_planned']} planned; "
        f"sessions failed {integ['sessions_failed']}; unplanned interruptions "
        f"{integ['unplanned_interruptions']}; stop reasons {integ['stop_reasons']}",
    ]
    for err in integ["session_errors"]:
        lines.append(f"- {err}")
    lines.append("")
    return "\n".join(lines)


def write_results(
    result: dict[str, Any], markdown: str, out_dir: Path, label: str
) -> tuple[Path, Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    p = result["parameters"]
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    stem = f"pipeline-sim-{stamp}-s{p['sessions']}t{p['turns_per_session']}" + (
        f"-{label}" if label else ""
    )
    json_path = out_dir / f"{stem}.json"
    md_path = out_dir / f"{stem}.md"
    json_path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(markdown, encoding="utf-8")
    return json_path, md_path


# --- command line ----------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    d = DEFAULT_PROFILE
    parser = argparse.ArgumentParser(
        prog="pipeline_bench",
        description=(
            "Run the real VoiceSession on the real event loop against SIMULATED providers whose "
            "latencies follow lognormal distributions, and report orchestration overhead. "
            "Results are simulation output, not production latency."
        ),
    )
    parser.add_argument("--sessions", type=int, default=10, help="concurrent sessions (default 10)")
    parser.add_argument("--turns", type=int, default=3, help="caller turns per session (default 3)")
    parser.add_argument("--seed", type=int, default=1, help="seed for the sampled latencies")
    for flag, default, help_text in (
        ("--stt-eot", d.stt_end_of_turn_ms, "STT end-of-turn delay after speech ends, ms"),
        ("--llm-first-token", d.llm_first_token_ms, "LLM time to first token, ms"),
        ("--llm-inter-token", d.llm_inter_token_ms, "LLM delay between tokens, ms"),
        ("--tts-first-audio", d.tts_first_audio_ms, "TTS delay to first audio, ms"),
        ("--tts-rate", d.tts_rate, "TTS synthesis speed as a multiple of real time"),
        ("--carrier-latency", d.carrier_one_way_ms, "carrier one-way latency, ms"),
    ):
        parser.add_argument(
            flag,
            type=Lognormal.parse,
            default=default,
            metavar="MEDIAN[:SIGMA]",
            help=f"{help_text}; lognormal median and sigma of ln x (default {default})",
        )
    parser.add_argument(
        "--endpointing", choices=("provider", "silence", "hybrid"), default="provider"
    )
    parser.add_argument("--speculation", action="store_true", help="enable speculative generation")
    parser.add_argument("--caller-ms-per-word", type=float, default=300.0)
    parser.add_argument(
        "--speech-ms-per-char",
        type=int,
        default=60,
        help="synthesized speech duration per character",
    )
    parser.add_argument(
        "--turn-gap-s", type=float, default=1.0, help="pause after a reply before the next turn"
    )
    parser.add_argument(
        "--ramp-s", type=float, default=1.0, help="spread session starts over this many seconds"
    )
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--label", default="", help="suffix for the result file names")
    parser.add_argument(
        "--no-write", action="store_true", help="print only; do not write result files"
    )
    parser.add_argument(
        "--include-turns", action="store_true", help="include per-turn rows in the JSON"
    )
    return parser


def config_from_args(args: argparse.Namespace) -> BenchConfig:
    return BenchConfig(
        sessions=args.sessions,
        turns=args.turns,
        seed=args.seed,
        profile=LatencyProfile(
            stt_end_of_turn_ms=args.stt_eot,
            llm_first_token_ms=args.llm_first_token,
            llm_inter_token_ms=args.llm_inter_token,
            tts_first_audio_ms=args.tts_first_audio,
            tts_rate=args.tts_rate,
            carrier_one_way_ms=args.carrier_latency,
        ),
        endpointing_mode=args.endpointing,
        speculation=args.speculation,
        caller_ms_per_word=args.caller_ms_per_word,
        speech_ms_per_char=args.speech_ms_per_char,
        turn_gap_s=args.turn_gap_s,
        ramp_s=args.ramp_s,
        out_dir=args.out_dir,
        label=args.label,
        write_files=not args.no_write,
        include_turns=args.include_turns,
    )


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        cfg = config_from_args(args)
        cfg.validate()
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    print(f"{SIMULATION_NOTICE}\n", file=sys.stderr)
    result = asyncio.run(run_benchmark(cfg))
    markdown = render_markdown(result)
    print(markdown)
    if cfg.write_files:
        json_path, md_path = write_results(result, markdown, cfg.out_dir, cfg.label)
        print(f"wrote {json_path.name} and {md_path.name} to {cfg.out_dir}", file=sys.stderr)
    integ = result["integrity"]
    return 1 if integ["sessions_failed"] or not result["totals"]["turns_measured"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
