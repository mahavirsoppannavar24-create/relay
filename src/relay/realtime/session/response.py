"""One assistant response: the per-response task scope.

A response runs as one task owning a ``TaskGroup``:

* ``llm_reader`` (one per tool round) streams dialogue events into a bounded queue;
* the response body consumes that queue: text deltas go through the clause chunker into the
  current TTS utterance, tool requests start tool executions;
* one ``tts_reader`` per utterance turns synthesized chunks into 20 ms frames and queues
  them, with their playback marks, on the pacer (blocking when the pacer is full);
* read-only tool calls.

Side-effecting tool calls are submitted to the session's commit group instead and awaited
through ``asyncio.shield``.

The controller interrupts a response by gating it (``gate()`` cancels the LLM reader and
stops further text reaching TTS), cancelling its synthesis streams, flushing the pacer and
then cancelling the whole task. Nothing in here mutates turn state; progress is reported to
the controller as inbox messages, and the controller reads the records (rounds, utterances)
only after the task has finished or been cancelled.

Utterances are sequenced: utterance ``k+1`` queues frames only after utterance ``k`` has
queued its last frame, so the pacer's FIFO order is the playback order.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace

from relay.dialogue.types import (
    DialogueEvent,
    DialoguePurpose,
    DialogueRequest,
    Message,
    ResponseComplete,
    TextDelta,
    TextPart,
    ToolCall,
    ToolCallRequested,
    ToolEffect,
    ToolResult,
    ToolResultPart,
    ToolSpec,
    ToolUsePart,
    validate_history,
)
from relay.domain.errors import ProviderError
from relay.observability import names
from relay.observability.instruments import tracer
from relay.realtime.audio import AudioFormat, AudioFrame, FrameAssembler
from relay.realtime.contracts import (
    SessionEvent,
    SpokenGuidance,
    VoiceSessionConfig,
    VoiceSessionContext,
    VoiceSessionDependencies,
)
from relay.realtime.protocols import SynthesisStream
from relay.realtime.session.chunker import ClauseChunker
from relay.realtime.session.history import ConversationHistory, PendingResult
from relay.realtime.session.marks import MarkLedger, MarkPlacer, word_aligned_prefix
from relay.realtime.session.metrics import VoiceMetrics
from relay.realtime.session.pacer import Pacer
from relay.realtime.session.providers import SynthesisUnavailable, SynthLink, closing_iter
from relay.realtime.session.state import (
    AudioQueued,
    InboxMessage,
    ResponseDone,
    ResponseKind,
    ResponseOutcome,
)
from relay.realtime.session.tools import CommitGroup, execute_tool, tool_context, tool_key

log = logging.getLogger(__name__)

_LLM_QUEUE_SIZE = 256


@dataclass(eq=False, slots=True)
class SessionServices:
    """What a response needs from the session. Constructed once per call."""

    deps: VoiceSessionDependencies
    context: VoiceSessionContext
    config: VoiceSessionConfig
    fmt: AudioFormat
    pacer: Pacer
    ledger: MarkLedger
    synth: SynthLink
    commit: CommitGroup
    history: ConversationHistory
    tool_specs: dict[str, ToolSpec]
    emit: Callable[[SessionEvent], Awaitable[None]]
    post: Callable[[InboxMessage], None]
    metrics: VoiceMetrics
    seq_counter: int = 0

    def allocate_seq(self) -> int:
        seq = self.seq_counter
        self.seq_counter += 1
        return seq


@dataclass(eq=False, slots=True)
class Utterance:
    seq: int
    utterance_id: str
    interruptible: bool
    text: str = ""
    """Exactly the text pushed to TTS; checkpoint offsets index into it."""
    stream: SynthesisStream | None = None
    queued_done: asyncio.Event = field(default_factory=asyncio.Event)
    complete: bool = False
    """All audio and the final mark were queued."""


@dataclass(eq=False, slots=True)
class ToolRecord:
    call: ToolCall
    effect: ToolEffect
    key: str
    task: asyncio.Task[ToolResult] | None = None
    result: ToolResult | None = None


@dataclass(eq=False, slots=True)
class RoundRecord:
    fixed: bool = False
    """Text not produced by the model (greeting, guidance, fallback, closing)."""
    text: str = ""
    """Everything generated in this round, including text never sent to TTS."""
    utterance: Utterance | None = None
    tools: list[ToolRecord] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class Reconciled:
    generated_text: str
    heard_text: str
    fully_played: bool
    segments: tuple[
        tuple[tuple[TextPart | ToolUsePart, ...], tuple[tuple[str, PendingResult], ...]], ...
    ]
    """Per round: assistant parts for history and the results answering their tool calls."""
    cancelled_tools: tuple[ToolRecord, ...]


class _End:
    pass


@dataclass(slots=True)
class _Attempt:
    delivered: bool = False


class _SpeculationStopped:
    pass


@dataclass(frozen=True, slots=True)
class _Failed:
    error: ProviderError


type _QueueItem = DialogueEvent | _End | _SpeculationStopped | _Failed


class SynthFailed(Exception):
    pass


class Response:
    def __init__(
        self,
        services: SessionServices,
        *,
        response_id: int,
        kind: ResponseKind,
        turn_id: str | None,
        fixed_text: str | None = None,
        interruptible: bool = True,
        guidance: SpokenGuidance | None = None,
        speculative_messages: tuple[Message, ...] | None = None,
        then_hangup: bool = False,
    ) -> None:
        self._s = services
        self.id = response_id
        self.kind = kind
        self.turn_id = turn_id
        self.user_turn_id: str | None = None
        self.endpoint_at: float | None = None
        self.fixed_text = fixed_text
        self.interruptible = interruptible
        self.guidance = guidance
        self.then_hangup = then_hangup
        self.speculative = speculative_messages is not None
        self._spec_messages = speculative_messages
        self._adopted = asyncio.Event()
        self.rounds: list[RoundRecord] = []
        self.utterances: list[Utterance] = []
        self._guidance_utterance: Utterance | None = None
        self.first_token_at: float | None = None
        self.first_audio_sent_at: float | None = None
        self.gated = False
        self.done = False
        self.outcome: ResponseOutcome | None = None
        self.tool_stopped = False
        self.failed_before_adoption = False
        self.dialogue_error: str | None = None
        self._tg: asyncio.TaskGroup | None = None
        self._llm_task: asyncio.Task[None] | None = None
        self._spec_queue: asyncio.Queue[_QueueItem] | None = None
        self._last_utterance: Utterance | None = None
        self._audio_queued = False

    # -- controller-facing API (synchronous unless noted)

    @property
    def adoptable(self) -> bool:
        return self.speculative and not self.tool_stopped and not self.failed_before_adoption

    def adopt(self, *, turn_id: str, user_turn_id: str, endpoint_at: float) -> None:
        self.turn_id = turn_id
        self.user_turn_id = user_turn_id
        self.endpoint_at = endpoint_at
        self._adopted.set()

    def gate(self) -> None:
        """Stop the model: no further text reaches TTS."""
        self.gated = True
        if self._llm_task is not None:
            self._llm_task.cancel()

    async def cancel_synthesis(self) -> None:
        for utterance in self.utterances:
            stream = utterance.stream
            if stream is None or self._s.ledger.played(utterance.seq):
                continue
            try:
                await stream.cancel()
            except ProviderError as exc:
                log.warning("tts.cancel_failed", extra={"error": str(exc)})

    def owns(self, seq: int) -> bool:
        return any(u.seq == seq for u in self.utterances)

    def is_model_utterance(self, seq: int) -> bool:
        return any(
            r.utterance is not None and r.utterance.seq == seq and not r.fixed for r in self.rounds
        )

    def interruptible_now(self) -> bool:
        if not self.interruptible:
            return False
        if self.guidance is not None:
            guidance = self._guidance_utterance
            if guidance is None or not self._s.ledger.played(guidance.seq):
                return False
        return all(u.interruptible or self._s.ledger.played(u.seq) for u in self.utterances)

    def playing_text(self) -> str:
        return " ".join(u.text for u in self.utterances if not self._s.ledger.played(u.seq))

    def played_out(self) -> bool:
        return all(self._s.ledger.played(u.seq) for u in self.utterances)

    def reconcile(self) -> Reconciled:
        ledger = self._s.ledger
        generated: list[str] = []
        heard: list[str] = []
        complete_so_far = True
        segments = []
        cancelled: list[ToolRecord] = []
        for rnd in self.rounds:
            text = rnd.text.strip()
            if text:
                generated.append(text)
            heard_round = ""
            if complete_so_far:
                utterance = rnd.utterance
                if utterance is None:
                    complete_so_far = not text
                elif ledger.played(utterance.seq):
                    heard_round = utterance.text.strip()
                    complete_so_far = heard_round == text
                else:
                    heard_round = word_aligned_prefix(
                        utterance.text, ledger.heard_offset(utterance.seq)
                    )
                    complete_so_far = False
                if heard_round:
                    heard.append(heard_round)
            parts: list[TextPart | ToolUsePart] = [TextPart(heard_round)] if heard_round else []
            results: list[tuple[str, PendingResult]] = []
            for record in rnd.tools:
                result = record.result
                task = record.task
                if (
                    result is None
                    and task is not None
                    and task.done()
                    and not task.cancelled()
                    and task.exception() is None
                ):
                    result = replace(task.result(), call_id=record.call.call_id)
                pending: PendingResult | None = result
                if (
                    pending is None
                    and record.effect is ToolEffect.SIDE_EFFECTING
                    and task is not None
                ):
                    pending = task
                if pending is None:
                    cancelled.append(record)
                    continue
                parts.append(
                    ToolUsePart(record.call.call_id, record.call.name, record.call.arguments)
                )
                results.append((record.call.call_id, pending))
            segments.append((tuple(parts), tuple(results)))
        return Reconciled(
            generated_text=" ".join(generated),
            heard_text=" ".join(heard),
            fully_played=complete_so_far,
            segments=tuple(segments),
            cancelled_tools=tuple(cancelled),
        )

    # -- the task

    async def run(self) -> None:
        outcome = ResponseOutcome.COMPLETED
        detail = ""
        attributes = {names.ATTR_CONVERSATION_ID: self._s.context.conversation_id}
        with tracer().start_as_current_span(names.SPAN_VOICE_TURN, attributes=attributes) as span:
            try:
                async with asyncio.TaskGroup() as tg:
                    self._tg = tg
                    await self._body()
            except* (SynthFailed, SynthesisUnavailable) as group:
                outcome = ResponseOutcome.SYNTH_FAILED
                detail = str(group.exceptions[0])
            if outcome is ResponseOutcome.COMPLETED and self.dialogue_error is not None:
                outcome = ResponseOutcome.DIALOGUE_FAILED
                detail = self.dialogue_error
            if self.turn_id is not None:
                span.set_attribute(names.ATTR_TURN_ID, self.turn_id)
            span.set_attribute(names.ATTR_OUTCOME, outcome.value)
        self.done = True
        self.outcome = outcome
        self._s.post(ResponseDone(self.id, outcome, detail))

    async def _body(self) -> None:
        if self._spec_messages is not None:
            self._spec_queue = self._start_llm(self._request(self._spec_messages))
            await self._adopted.wait()
        if self.fixed_text is not None:
            await self._speak_fixed(self.fixed_text, interruptible=self.interruptible)
            return
        if self.guidance is not None:
            self._guidance_utterance = await self._speak_fixed(
                self.guidance.text, interruptible=False
            )
        await self._dialogue()

    # -- dialogue rounds

    def _system(self) -> str:
        sections = [self._s.context.system_prompt]
        for note in self._s.history.notes:
            sections.append(f'Earlier in this call you said (the caller heard it): "{note}"')
        if self.guidance is not None:
            sections.append(
                "You have just read the caller this safety guidance, verbatim: "
                f'"{self.guidance.text}". Do not repeat or contradict it; continue the '
                "conversation."
            )
        return "\n\n".join(s for s in sections if s)

    def _request(self, messages: tuple[Message, ...]) -> DialogueRequest:
        validate_history(messages)
        cfg = self._s.config
        return DialogueRequest(
            purpose=DialoguePurpose.VOICE,
            system=self._system(),
            messages=messages,
            tools=tuple(self._s.tool_specs.values()),
            max_tokens=cfg.llm_max_tokens,
            temperature=cfg.llm_temperature,
            metadata={
                "conversation_id": self._s.context.conversation_id,
                "turn_id": self.turn_id or "speculative",
            },
        )

    def _messages(self) -> tuple[Message, ...]:
        messages = list(self._s.history.snapshot())
        for rnd in self.rounds:
            if rnd.fixed or not rnd.tools:
                continue
            uses: list[TextPart | ToolUsePart] = (
                [TextPart(rnd.text.strip())] if rnd.text.strip() else []
            )
            results: list[ToolResultPart] = []
            for record in rnd.tools:
                assert record.result is not None
                uses.append(
                    ToolUsePart(record.call.call_id, record.call.name, record.call.arguments)
                )
                results.append(
                    ToolResultPart(
                        record.call.call_id, record.result.content, record.result.is_error
                    )
                )
            messages.append(Message("assistant", tuple(uses)))
            messages.append(Message("user", tuple(results)))
        return tuple(messages)

    async def _dialogue(self) -> None:
        max_rounds = self._s.config.max_tool_rounds
        for index in range(max_rounds + 1):
            rnd = RoundRecord()
            if index == 0 and self._spec_queue is not None:
                queue = self._spec_queue
            else:
                await self._s.history.settle()
                queue = self._start_llm(self._request(self._messages()))
            self.rounds.append(rnd)
            await self._consume_round(queue, rnd, allow_tools=index < max_rounds)
            if self.dialogue_error is not None or not rnd.tools:
                return
            await self._await_tools(rnd)
            if index == max_rounds:
                return

    def _start_llm(self, request: DialogueRequest) -> asyncio.Queue[_QueueItem]:
        assert self._tg is not None
        queue: asyncio.Queue[_QueueItem] = asyncio.Queue(_LLM_QUEUE_SIZE)
        self._llm_task = self._tg.create_task(self._llm_reader(request, queue), name="llm_reader")
        return queue

    async def _llm_reader(self, request: DialogueRequest, queue: asyncio.Queue[_QueueItem]) -> None:
        model = self._s.deps.model
        attributes = {
            names.ATTR_PROVIDER: model.name,
            names.ATTR_CONVERSATION_ID: self._s.context.conversation_id,
        }
        with tracer().start_as_current_span(names.SPAN_VOICE_LLM, attributes=attributes):
            retried = False
            while True:
                attempt = _Attempt()
                error = await self._stream_once(request, queue, attempt)
                if error is None:
                    return
                self._s.metrics.count(
                    names.M_PROVIDER_ERRORS, attributes={names.ATTR_PROVIDER: model.name}
                )
                if not attempt.delivered and not retried and error.retryable:
                    # Nothing reached the caller yet: one retry inside the turn.
                    retried = True
                    log.warning("llm.retry", extra={"error": str(error)})
                    continue
                if self.speculative and not self._adopted.is_set():
                    self.failed_before_adoption = True
                await queue.put(_Failed(error))
                return

    async def _stream_once(
        self, request: DialogueRequest, queue: asyncio.Queue[_QueueItem], attempt: _Attempt
    ) -> ProviderError | None:
        model = self._s.deps.model
        try:
            async with model.stream(request) as events:
                async for event in events:
                    if (
                        isinstance(event, ToolCallRequested)
                        and self.speculative
                        and not self._adopted.is_set()
                    ):
                        # Speculation never executes tools: the request stops here and the
                        # response cannot be adopted.
                        self.tool_stopped = True
                        await queue.put(_SpeculationStopped())
                        return None
                    attempt.delivered = True
                    await queue.put(event)
                    if isinstance(event, ResponseComplete):
                        return None
        except ProviderError as exc:
            return exc
        return ProviderError(model.name, "stream ended without ResponseComplete")

    async def _consume_round(
        self, queue: asyncio.Queue[_QueueItem], rnd: RoundRecord, *, allow_tools: bool
    ) -> None:
        loop = asyncio.get_running_loop()
        chunker = ClauseChunker(self._s.config.chunking)
        while True:
            item = await queue.get()
            if isinstance(item, TextDelta):
                if self.first_token_at is None:
                    self.first_token_at = loop.time()
                rnd.text += item.text
                for chunk in chunker.push(item.text):
                    await self._speak(rnd, chunk)
            elif isinstance(item, ToolCallRequested):
                self._start_tool(item.call, rnd, allowed=allow_tools)
            elif isinstance(item, _Failed):
                # Text already sent to TTS is still voiced (the caller hears a complete
                # clause); the unfinished clause in the chunker is dropped. The response
                # reports the failure once its audio is queued.
                self.dialogue_error = str(item.error)
                break
            else:
                break  # ResponseComplete, _End, or a stopped speculation (never adopted)
        rest = chunker.flush()
        if rest and self.dialogue_error is None:
            await self._speak(rnd, rest)
        if rnd.utterance is not None and not self.gated:
            await self._end_input(rnd.utterance)

    async def _speak(self, rnd: RoundRecord, chunk: str) -> None:
        if self.gated:
            return
        if rnd.utterance is None:
            chunk = chunk.lstrip()
            if not chunk:
                return
            rnd.utterance = await self._open_utterance(interruptible=True)
        await self._push(rnd.utterance, chunk)

    # -- tools

    def _start_tool(self, call: ToolCall, rnd: RoundRecord, *, allowed: bool) -> None:
        s = self._s
        spec = s.tool_specs.get(call.name)
        effect = spec.effect if spec is not None else ToolEffect.READ_ONLY
        key = tool_key(call.name, s.context.conversation_id, call.arguments)
        record = ToolRecord(call, effect, key)
        rnd.tools.append(record)
        if not allowed:
            record.result = ToolResult(
                call.call_id,
                "Not executed: the tool-call limit for this turn was reached.",
                is_error=True,
            )
            return
        if spec is None:
            record.result = ToolResult(call.call_id, f"Unknown tool: {call.name}", is_error=True)
            return
        assert self.turn_id is not None
        assert self._tg is not None
        ctx = tool_context(
            portfolio_id=s.context.portfolio_id,
            conversation_id=s.context.conversation_id,
            party_id=s.context.party_id,
            turn_id=self.turn_id,
            key=key,
            spec=spec,
            clock=s.deps.clock,
        )
        if effect is ToolEffect.SIDE_EFFECTING:
            record.task = s.commit.submit(call, spec, ctx)
        else:
            record.task = self._tg.create_task(
                execute_tool(s.deps.tools, call, spec, ctx, emit=s.emit, clock=s.deps.clock),
                name=f"tool:{call.name}",
            )

    async def _await_tools(self, rnd: RoundRecord) -> None:
        for record in rnd.tools:
            if record.result is not None or record.task is None:
                continue
            if record.effect is ToolEffect.SIDE_EFFECTING:
                result = await asyncio.shield(record.task)
            else:
                result = await record.task
            record.result = replace(result, call_id=record.call.call_id)

    # -- speech

    async def _speak_fixed(self, text: str, *, interruptible: bool) -> Utterance | None:
        rnd = RoundRecord(fixed=True, text=text)
        self.rounds.append(rnd)
        body = text.strip()
        if not body:
            return None
        utterance = await self._open_utterance(interruptible=interruptible)
        rnd.utterance = utterance
        await self._push(utterance, body)
        await self._end_input(utterance)
        return utterance

    async def _open_utterance(self, *, interruptible: bool) -> Utterance:
        s = self._s
        seq = s.allocate_seq()
        utterance = Utterance(seq, f"{s.context.conversation_id}.u{seq}", interruptible)
        self.utterances.append(utterance)
        s.ledger.open(seq)
        try:
            utterance.stream = await s.synth.start(utterance.utterance_id)
        except ProviderError as exc:
            raise SynthFailed(str(exc)) from exc
        previous, self._last_utterance = self._last_utterance, utterance
        assert self._tg is not None
        self._tg.create_task(self._tts_reader(utterance, previous), name=f"tts_reader:u{seq}")
        return utterance

    async def _push(self, utterance: Utterance, text: str) -> None:
        assert utterance.stream is not None
        try:
            await utterance.stream.push_text(text)
        except ProviderError as exc:
            raise SynthFailed(str(exc)) from exc
        utterance.text += text

    async def _end_input(self, utterance: Utterance) -> None:
        assert utterance.stream is not None
        try:
            await utterance.stream.end_input()
        except ProviderError as exc:
            raise SynthFailed(str(exc)) from exc

    async def _tts_reader(self, utterance: Utterance, previous: Utterance | None) -> None:
        s = self._s
        assert utterance.stream is not None
        assembler = FrameAssembler(s.fmt, s.config.pacing.frame_ms)
        placer = MarkPlacer(
            s.ledger,
            utterance.seq,
            min_interval_ms=s.config.marks.min_interval_ms,
            frame_ms=s.config.pacing.frame_ms,
        )
        attributes = {names.ATTR_PROVIDER: s.synth.name}
        with tracer().start_as_current_span(names.SPAN_VOICE_TTS, attributes=attributes):
            try:
                if previous is not None:
                    await previous.queued_done.wait()
                last = False
                async with closing_iter(utterance.stream.chunks()) as chunks:
                    async for chunk in chunks:
                        if self.gated:
                            break
                        placer.add(chunk.checkpoints)
                        for frame in assembler.push(chunk.audio):
                            if not await self._queue_frame(utterance, frame, placer):
                                return
                        if chunk.is_last:
                            last = True
                            break
                if self.gated:
                    return
                if not last:
                    raise SynthFailed(f"{s.synth.name}: synthesis ended before the last chunk")
                tail = assembler.flush()
                if tail is not None and not await self._queue_frame(utterance, tail, placer):
                    return
                final = placer.final(len(utterance.text))
                s.pacer.put_mark(utterance.seq, final.name)
                utterance.complete = True
            except ProviderError as exc:
                raise SynthFailed(str(exc)) from exc
            finally:
                utterance.queued_done.set()
                s.pacer.end(utterance.seq)

    async def _queue_frame(
        self, utterance: Utterance, frame: AudioFrame, placer: MarkPlacer
    ) -> bool:
        s = self._s
        if not await s.pacer.put_frame(utterance.seq, frame):
            return False
        if not self._audio_queued:
            self._audio_queued = True
            s.post(AudioQueued(self.id))
        mark = placer.frame_queued()
        if mark is not None:
            s.pacer.put_mark(utterance.seq, mark.name)
        return True
