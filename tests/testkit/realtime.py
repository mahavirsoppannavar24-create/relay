"""Scripted test doubles for the voice engine's provider seams (tests only).

All doubles run on the event loop clock, so under ``VirtualTimeLoop`` every interaction has
an exact, reproducible virtual timestamp. Each double records what happened to it so tests
can assert ordering (e.g. "no media frame reached the carrier after clear") and ground
truth (e.g. "which characters did the caller actually hear").

Ground-truth audio tagging: ``ScriptedSynthesizer`` stamps every 20 ms frame it produces
with ``(utterance_seq, frame_index)``; ``ScriptedCarrier`` decodes the stamp of every frame
it plays. Together they reconstruct exactly how much of each utterance was audible, which
``ScriptedSynthesizer.voiced_text`` maps back to text.
"""

from __future__ import annotations

import asyncio
import contextlib
import math
import struct
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Sequence
from dataclasses import dataclass, field
from typing import Literal

from relay.dialogue.types import (
    DialogueEvent,
    DialogueRequest,
    ResponseComplete,
    StopReason,
    TextDelta,
    ToolCall,
    ToolCallRequested,
    ToolContext,
    ToolResult,
    ToolSpec,
    Usage,
)
from relay.domain.enums import Channel
from relay.domain.errors import TransportClosed
from relay.realtime.audio import FRAME_MS, MULAW_8K, MULAW_SILENCE, AudioFormat, AudioFrame
from relay.realtime.contracts import SessionEvent
from relay.realtime.protocols import (
    CallInfo,
    DtmfReceived,
    InboundAudio,
    MarkAcknowledged,
    RecognitionEvent,
    StreamStarted,
    StreamStopped,
    SynthesisChunk,
    TextCheckpoint,
    TransportEvent,
)
from relay.realtime.protocols import StopReason as StreamStopReason

FRAME_BYTES = MULAW_8K.bytes_for_ms(FRAME_MS)
_TAG = struct.Struct(">4sII")
_MAGIC = b"RLY1"


def tag_frame(utterance_seq: int, frame_index: int) -> bytes:
    header = _TAG.pack(_MAGIC, utterance_seq, frame_index)
    return header + bytes([MULAW_SILENCE]) * (FRAME_BYTES - len(header))


def read_tag(frame: bytes) -> tuple[int, int] | None:
    if len(frame) < _TAG.size:
        return None
    magic, seq, idx = _TAG.unpack_from(frame)
    return (seq, idx) if magic == _MAGIC else None


def _now() -> float:
    return asyncio.get_running_loop().time()


def default_call(carrier: str = "test-carrier") -> CallInfo:
    return CallInfo(
        carrier=carrier,
        call_id="CA-test",
        stream_id="MZ-test",
        from_number="+15555550100",
        to_number="+15555550199",
        inbound_format=MULAW_8K,
        outbound_format=MULAW_8K,
        parameters={},
    )


# --- carrier -------------------------------------------------------------------------------


@dataclass(frozen=True)
class OutboundOp:
    at: float
    kind: Literal["media", "mark", "clear", "hangup"]
    mark: str | None = None
    tag: tuple[int, int] | None = None


@dataclass(frozen=True)
class PlayedFrame:
    tag: tuple[int, int] | None
    started_at: float
    played_ms: float
    """20.0 for a fully played frame; less when ``clear`` cut it short."""


@dataclass(frozen=True)
class MarkEcho:
    name: str
    at: float
    """Carrier-side time the echo was generated."""
    flushed: bool
    """Ground truth: True when echoed because of ``clear`` (audio before it never played)."""


class _Link:
    """One direction of the carrier WebSocket: messages arrive in send order after a fixed
    latency. (Separate ``call_later`` timers with equal deadlines are not delivered in FIFO
    order by asyncio's timer heap, so ordering is enforced here.)"""

    def __init__(self, latency_s: float) -> None:
        self._latency = latency_s
        self._queue: deque[tuple[float, Callable[..., object], tuple[object, ...]]] = deque()
        self._timer: asyncio.TimerHandle | None = None
        self._closed = False

    def send(self, fn: Callable[..., object], *args: object) -> None:
        if self._closed:
            return
        loop = asyncio.get_running_loop()
        self._queue.append((loop.time() + self._latency, fn, args))
        if self._timer is None:
            self._timer = loop.call_at(self._queue[0][0], self._deliver)

    def _deliver(self) -> None:
        loop = asyncio.get_running_loop()
        self._timer = None
        now = loop.time() + 1e-9
        while self._queue and self._queue[0][0] <= now and not self._closed:
            _, fn, args = self._queue.popleft()
            fn(*args)
        if self._queue and not self._closed:
            self._timer = loop.call_at(self._queue[0][0], self._deliver)

    def close(self) -> None:
        self._closed = True
        self._queue.clear()
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None


class ScriptedCarrier:
    """``MediaTransport`` double that models a carrier's playback buffer.

    Semantics follow the Twilio / Telnyx documentation: outbound media is buffered and played
    in order at real-time rate; a ``mark`` is echoed when playback reaches it (immediately if
    nothing is buffered); ``clear`` stops the current frame, drops buffered audio and echoes
    every pending mark. Messages travel with configurable one-way latencies, so the classic
    race (a mark echoed for played audio while our ``clear`` is still in flight) occurs
    naturally.
    """

    def __init__(
        self,
        *,
        call: CallInfo | None = None,
        downlink_latency_ms: float = 40.0,
        uplink_latency_ms: float = 40.0,
        hangup_at_s: float | None = None,
        dtmf: Sequence[tuple[float, str]] = (),
        inbound_audio: bool = True,
    ) -> None:
        self.call = call or default_call()
        self._down = downlink_latency_ms / 1000.0
        self._up = uplink_latency_ms / 1000.0
        self._downlink = _Link(self._down)
        self._uplink = _Link(self._up)
        self._hangup_at = hangup_at_s
        self._dtmf = list(dtmf)
        self._inbound_audio = inbound_audio
        self._events: asyncio.Queue[TransportEvent] = asyncio.Queue()
        self._buffer: deque[tuple[str, bytes | str]] = deque()
        self._current: tuple[bytes, float, asyncio.TimerHandle] | None = None
        self._started = False
        self._stopped = False
        self._closed = False
        self._handles: list[asyncio.TimerHandle] = []
        self.sent: list[OutboundOp] = []
        self.played: list[PlayedFrame] = []
        self.dropped_frames: list[tuple[int, int] | None] = []
        self.mark_echoes: list[MarkEcho] = []
        self.clears_applied_at: list[float] = []
        self.hangup_requested_at: float | None = None

    @property
    def carrier(self) -> str:
        return self.call.carrier

    # -- engine-facing API

    async def events(self) -> AsyncIterator[TransportEvent]:
        if self._started:
            raise RuntimeError("events() may be iterated once")
        self._started = True
        self._uplink.send(self._events.put_nowait, StreamStarted(self.call))
        if self._inbound_audio:
            self._schedule(self._up + FRAME_MS / 1000.0, self._inbound_tick)
        for at, digit in self._dtmf:
            self._schedule(at + self._up, self._emit_unless_stopped, DtmfReceived(digit))
        if self._hangup_at is not None:
            self._schedule(
                self._hangup_at + self._up,
                self._stop,
                StreamStopped(StreamStopReason.CALLER_HANGUP),
            )
        while True:
            event = await self._events.get()
            yield event
            if isinstance(event, StreamStopped):
                return

    async def send_audio(self, frame: AudioFrame) -> None:
        self._check_open()
        self.sent.append(OutboundOp(_now(), "media", tag=read_tag(frame.data)))
        self._downlink.send(self._carrier_media, frame.data)

    async def send_mark(self, name: str) -> None:
        self._check_open()
        self.sent.append(OutboundOp(_now(), "mark", mark=name))
        self._downlink.send(self._carrier_mark, name)

    async def clear(self) -> None:
        self._check_open()
        self.sent.append(OutboundOp(_now(), "clear"))
        self._downlink.send(self._carrier_clear)

    async def hangup(self) -> None:
        if self.hangup_requested_at is not None:
            return
        self.hangup_requested_at = _now()
        self.sent.append(OutboundOp(_now(), "hangup"))
        self._downlink.send(self._stop, StreamStopped(StreamStopReason.LOCAL_HANGUP))

    async def close(self) -> None:
        self._closed = True
        self._downlink.close()
        self._uplink.close()
        for handle in self._handles:
            handle.cancel()
        self._handles.clear()
        if self._current is not None:
            self._current[2].cancel()
            self._current = None

    # -- ground truth helpers

    def heard_ms(self, utterance_seq: int) -> float:
        return sum(
            p.played_ms for p in self.played if p.tag is not None and p.tag[0] == utterance_seq
        )

    def ops_after(self, t: float) -> list[OutboundOp]:
        return [op for op in self.sent if op.at > t]

    # -- simulation internals

    def _check_open(self) -> None:
        if self._closed or self._stopped:
            raise TransportClosed("scripted carrier stream is closed")

    def _schedule(self, delay: float, fn: Callable[..., object], *args: object) -> None:
        loop = asyncio.get_running_loop()
        self._handles.append(loop.call_later(delay, fn, *args))

    def _emit_unless_stopped(self, event: TransportEvent) -> None:
        if not self._stopped:
            self._events.put_nowait(event)

    def _inbound_tick(self) -> None:
        if self._stopped or self._closed:
            return
        silence = AudioFrame(bytes([MULAW_SILENCE]) * FRAME_BYTES, self.call.inbound_format)
        self._events.put_nowait(InboundAudio(silence))
        self._schedule(FRAME_MS / 1000.0, self._inbound_tick)

    def _stop(self, event: StreamStopped) -> None:
        if self._stopped:
            return
        self._stopped = True
        if self._current is not None:
            data, started, handle = self._current
            handle.cancel()
            self.played.append(PlayedFrame(read_tag(data), started, (_now() - started) * 1000))
            self._current = None
        self._buffer.clear()
        self._events.put_nowait(event)

    def _carrier_media(self, data: bytes) -> None:
        if self._stopped:
            return
        self._buffer.append(("frame", data))
        if self._current is None:
            self._advance()

    def _carrier_mark(self, name: str) -> None:
        if self._stopped:
            return
        self._buffer.append(("mark", name))
        if self._current is None:
            self._advance()

    def _advance(self) -> None:
        loop = asyncio.get_running_loop()
        while self._buffer:
            kind, item = self._buffer.popleft()
            if kind == "mark":
                assert isinstance(item, str)
                self._echo(item, flushed=False)
                continue
            assert isinstance(item, bytes)
            duration = MULAW_8K.duration_ms(len(item)) / 1000.0
            handle = loop.call_later(duration, self._frame_done)
            self._current = (item, _now(), handle)
            return
        self._current = None

    def _frame_done(self) -> None:
        assert self._current is not None
        data, started, _ = self._current
        self.played.append(PlayedFrame(read_tag(data), started, MULAW_8K.duration_ms(len(data))))
        self._current = None
        self._advance()

    def _carrier_clear(self) -> None:
        if self._stopped:
            return
        if self._current is not None:
            data, started, handle = self._current
            handle.cancel()
            self.played.append(PlayedFrame(read_tag(data), started, (_now() - started) * 1000))
            self._current = None
        for kind, item in self._buffer:
            if kind == "mark":
                assert isinstance(item, str)
                self._echo(item, flushed=True)
            else:
                assert isinstance(item, bytes)
                self.dropped_frames.append(read_tag(item))
        self._buffer.clear()
        self.clears_applied_at.append(_now())

    def _echo(self, name: str, *, flushed: bool) -> None:
        self.mark_echoes.append(MarkEcho(name, _now(), flushed))
        self._uplink.send(self._emit_unless_stopped, MarkAcknowledged(name))


# --- speech recognition ---------------------------------------------------------------------


@dataclass
class RecognizerStreamRecord:
    opened_at: float
    closed_at: float | None = None
    frames_received: int = 0
    finalize_calls: list[float] = field(default_factory=list)


class ScriptedRecognizer:
    """``SpeechRecognizer`` double emitting scripted events at fixed offsets (seconds) from
    the moment ``open()`` is entered. Later opens (reconnects) use ``reopen_scripts`` in
    order, or an empty script."""

    def __init__(
        self,
        script: Sequence[tuple[float, RecognitionEvent]],
        *,
        reopen_scripts: Sequence[Sequence[tuple[float, RecognitionEvent]]] = (),
    ) -> None:
        self._scripts = [list(script), *(list(s) for s in reopen_scripts)]
        self.streams: list[RecognizerStreamRecord] = []

    @property
    def name(self) -> str:
        return "scripted-stt"

    @contextlib.asynccontextmanager
    async def open(self, fmt: AudioFormat) -> AsyncIterator[_RecognitionStream]:
        index = len(self.streams)
        record = RecognizerStreamRecord(opened_at=_now())
        self.streams.append(record)
        script = self._scripts[index] if index < len(self._scripts) else []
        stream = _RecognitionStream(record, script)
        try:
            yield stream
        finally:
            record.closed_at = _now()


class _RecognitionStream:
    def __init__(
        self, record: RecognizerStreamRecord, script: list[tuple[float, RecognitionEvent]]
    ) -> None:
        self._record = record
        self._script = sorted(script, key=lambda item: item[0])

    async def send_audio(self, frame: AudioFrame) -> None:
        self._record.frames_received += 1

    async def finalize(self) -> None:
        self._record.finalize_calls.append(_now())

    async def events(self) -> AsyncGenerator[RecognitionEvent]:
        for offset, event in self._script:
            delay = self._record.opened_at + offset - _now()
            if delay > 0:
                await asyncio.sleep(delay)
            yield event
        await asyncio.Event().wait()  # stays open until the owner closes the stream


# --- speech synthesis -------------------------------------------------------------------------


@dataclass
class UtteranceRecord:
    utterance_id: str
    seq: int
    started_at: float
    pushes: list[tuple[float, str]] = field(default_factory=list)
    input_ended_at: float | None = None
    cancelled_at: float | None = None
    chunks_emitted: int = 0
    audio_ms_emitted: float = 0.0

    @property
    def text(self) -> str:
        return "".join(t for _, t in self.pushes)


class ScriptedSynthesizer:
    """``SpeechSynthesizer`` double with a deterministic text-to-audio timing model.

    Every character is voiced for ``ms_per_char`` milliseconds. Audio for available text is
    generated ``realtime_factor`` times faster than real time, after ``first_audio_ms`` from
    the first text push. Checkpoints are emitted at the end of every word.
    """

    def __init__(
        self,
        *,
        ms_per_char: int = 60,
        first_audio_ms: float = 150.0,
        chunk_ms: int = 100,
        realtime_factor: float = 5.0,
    ) -> None:
        if chunk_ms % FRAME_MS:
            raise ValueError("chunk_ms must be a multiple of the frame size")
        self.ms_per_char = ms_per_char
        self.first_audio_s = first_audio_ms / 1000.0
        self.chunk_ms = chunk_ms
        self.realtime_factor = realtime_factor
        self.utterances: list[UtteranceRecord] = []
        self.connections_opened = 0
        self.connections_closed = 0

    @property
    def name(self) -> str:
        return "scripted-tts"

    @contextlib.asynccontextmanager
    async def connect(self, fmt: AudioFormat) -> AsyncIterator[_SynthesisConnection]:
        self.connections_opened += 1
        try:
            yield _SynthesisConnection(self)
        finally:
            self.connections_closed += 1

    def voiced_text(self, utterance_seq: int, played_ms: float) -> str:
        """Ground truth: the characters whose audio fully played within ``played_ms``."""
        text = self.utterances[utterance_seq].text
        return text[: min(len(text), int(played_ms // self.ms_per_char))]


class _SynthesisConnection:
    def __init__(self, synth: ScriptedSynthesizer) -> None:
        self._synth = synth

    async def start(self, utterance_id: str) -> _SynthesisStream:
        record = UtteranceRecord(utterance_id, len(self._synth.utterances), _now())
        self._synth.utterances.append(record)
        return _SynthesisStream(self._synth, record)


class _SynthesisStream:
    def __init__(self, synth: ScriptedSynthesizer, record: UtteranceRecord) -> None:
        self._synth = synth
        self._record = record
        self._changed = asyncio.Event()
        self._frames_emitted = 0

    @property
    def utterance_id(self) -> str:
        return self._record.utterance_id

    async def push_text(self, text: str) -> None:
        if self._record.input_ended_at is not None:
            raise RuntimeError("push_text after end_input")
        self._record.pushes.append((_now(), text))
        self._changed.set()

    async def end_input(self) -> None:
        self._record.input_ended_at = _now()
        self._changed.set()

    async def cancel(self) -> None:
        if self._record.cancelled_at is None:
            self._record.cancelled_at = _now()
        self._changed.set()

    def _checkpoints(self, start_ms: float, end_ms: float) -> tuple[TextCheckpoint, ...]:
        text = self._record.text
        out = []
        for i in range(1, len(text) + 1):
            at_word_end = i == len(text) or (text[i].isspace() and not text[i - 1].isspace())
            audio_ms = i * self._synth.ms_per_char
            if at_word_end and start_ms < audio_ms <= end_ms:
                out.append(TextCheckpoint(int(audio_ms), i))
        return tuple(out)

    def _cancelled(self) -> bool:
        return self._record.cancelled_at is not None

    async def chunks(self) -> AsyncIterator[SynthesisChunk]:
        synth = self._synth
        while not self._record.pushes and not self._cancelled():
            self._changed.clear()
            await self._changed.wait()
        if self._cancelled():
            return
        await asyncio.sleep(synth.first_audio_s)
        frame_ms = float(FRAME_MS)
        while not self._cancelled():
            available_ms = len(self._record.text) * synth.ms_per_char
            ended = self._record.input_ended_at is not None
            emitted_ms = self._frames_emitted * frame_ms
            if ended:
                total_frames = math.ceil(available_ms / frame_ms)
            else:
                total_frames = int(available_ms // frame_ms)
            remaining = total_frames - self._frames_emitted
            if remaining <= 0:
                if ended:
                    return
                self._changed.clear()
                await self._changed.wait()
                continue
            n = min(remaining, synth.chunk_ms // FRAME_MS)
            await asyncio.sleep(n * frame_ms / 1000.0 / synth.realtime_factor)
            if self._cancelled():
                return
            audio = b"".join(
                tag_frame(self._record.seq, self._frames_emitted + k) for k in range(n)
            )
            end_ms = emitted_ms + n * frame_ms
            self._frames_emitted += n
            self._record.chunks_emitted += 1
            self._record.audio_ms_emitted = end_ms
            is_last = ended and self._frames_emitted >= total_frames
            yield SynthesisChunk(audio, self._checkpoints(emitted_ms, end_ms), is_last=is_last)
            if is_last:
                return


# --- dialogue model --------------------------------------------------------------------------


@dataclass(frozen=True)
class ScriptedResponse:
    steps: tuple[tuple[float, DialogueEvent], ...]
    """``(delay_s, event)`` pairs; each delay is relative to the previous event."""


def text_response(
    text: str, *, first_token_s: float = 0.25, per_token_s: float = 0.02
) -> ScriptedResponse:
    words = text.split(" ")
    steps: list[tuple[float, DialogueEvent]] = []
    for i, word in enumerate(words):
        piece = word if i == 0 else " " + word
        steps.append((first_token_s if i == 0 else per_token_s, TextDelta(piece)))
    steps.append((per_token_s, ResponseComplete(StopReason.END_TURN, Usage(10, len(words)))))
    return ScriptedResponse(tuple(steps))


def tool_response(
    preamble: str, call: ToolCall, *, first_token_s: float = 0.25, per_token_s: float = 0.02
) -> ScriptedResponse:
    base = text_response(preamble, first_token_s=first_token_s, per_token_s=per_token_s)
    steps = list(base.steps[:-1]) if preamble else []
    steps.append((per_token_s if preamble else first_token_s, ToolCallRequested(call)))
    steps.append((per_token_s, ResponseComplete(StopReason.TOOL_USE, Usage(10, 5))))
    return ScriptedResponse(tuple(steps))


@dataclass
class ModelStreamRecord:
    request: DialogueRequest
    opened_at: float
    closed_at: float | None = None
    events_delivered: int = 0
    completed: bool = False

    @property
    def cancelled(self) -> bool:
        return self.closed_at is not None and not self.completed


class ScriptedDialogueModel:
    """``DialogueModel`` double. Responses are consumed in order, or produced by a function
    of ``(request, call_index)``."""

    def __init__(
        self,
        responses: Sequence[ScriptedResponse] | Callable[[DialogueRequest, int], ScriptedResponse],
    ) -> None:
        self._responses = responses
        self.streams: list[ModelStreamRecord] = []

    @property
    def name(self) -> str:
        return "scripted-llm"

    @property
    def requests(self) -> list[DialogueRequest]:
        return [s.request for s in self.streams]

    def _next(self, request: DialogueRequest) -> ScriptedResponse:
        index = len(self.streams) - 1
        if callable(self._responses):
            return self._responses(request, index)
        if index >= len(self._responses):
            raise AssertionError(f"unexpected dialogue request #{index + 1}")
        return self._responses[index]

    @contextlib.asynccontextmanager
    async def stream(self, request: DialogueRequest) -> AsyncIterator[AsyncIterator[DialogueEvent]]:
        record = ModelStreamRecord(request, _now())
        self.streams.append(record)
        response = self._next(request)

        async def events() -> AsyncIterator[DialogueEvent]:
            for delay, event in response.steps:
                await asyncio.sleep(delay)
                record.events_delivered += 1
                if isinstance(event, ResponseComplete):
                    record.completed = True
                yield event

        try:
            yield events()
        finally:
            record.closed_at = _now()


# --- tools and observer --------------------------------------------------------------------------


@dataclass
class ToolExecution:
    call: ToolCall
    ctx: ToolContext
    started_at: float
    finished_at: float | None = None
    cancelled: bool = False


@dataclass(frozen=True)
class ScriptedTool:
    spec: ToolSpec
    duration_s: float
    result: Callable[[ToolCall], ToolResult]


class RecordingToolExecutor:
    def __init__(self, tools: Sequence[ScriptedTool]) -> None:
        self._tools = {t.spec.name: t for t in tools}
        self.executions: list[ToolExecution] = []

    def specs(self, channel: Channel) -> tuple[ToolSpec, ...]:
        return tuple(t.spec for t in self._tools.values())

    def executions_for_key(self, idempotency_key: str) -> list[ToolExecution]:
        return [e for e in self.executions if e.ctx.idempotency_key == idempotency_key]

    async def execute(self, call: ToolCall, ctx: ToolContext) -> ToolResult:
        tool = self._tools[call.name]
        record = ToolExecution(call, ctx, _now())
        self.executions.append(record)
        try:
            await asyncio.sleep(tool.duration_s)
        except asyncio.CancelledError:
            record.cancelled = True
            record.finished_at = _now()
            raise
        record.finished_at = _now()
        return tool.result(call)


class RecordingObserver:
    def __init__(self, *, delay_s: float = 0.0) -> None:
        self._delay = delay_s
        self.events: list[tuple[float, SessionEvent]] = []

    async def on_event(self, event: SessionEvent) -> None:
        if self._delay:
            await asyncio.sleep(self._delay)
        self.events.append((_now(), event))

    def of_type[E](self, kind: type[E]) -> list[E]:
        return [e for _, e in self.events if isinstance(e, kind)]
