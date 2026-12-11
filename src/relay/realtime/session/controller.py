"""The turn controller: the only task that mutates turn state.

Every input arrives as an inbox message; time-based conditions (silence timers, barge-in
debounce, speculation stability, playback timeout, maximum call length) are evaluated after
each message and when the earliest pending deadline passes, so there are no timer tasks.
Under the virtual-time loop the controller is therefore fully deterministic.

Lifecycle log records (logger ``relay.realtime.session.controller``, DEBUG) name each step of
an interruption in the order it happened; they carry no transcript text.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging

from relay.domain.errors import TransportClosed
from relay.observability import names
from relay.observability.instruments import tracer
from relay.realtime.contracts import (
    AssistantTurnCommitted,
    CallConnected,
    CallDisconnected,
    EndCause,
    EndpointReason,
    SafetyTriggered,
    SpokenGuidance,
    ToolFinished,
    TurnLatency,
    UserTurnCommitted,
)
from relay.realtime.protocols import (
    CallInfo,
    EndOfTurn,
    MediaTransport,
    SpeechStarted,
    StopReason,
    TranscriptUpdate,
)
from relay.realtime.session.barge_in import BargeInCandidate, Verdict, compact, evaluate
from relay.realtime.session.endpointing import TurnAccumulator, decide, join_text
from relay.realtime.session.providers import RecognizerLink
from relay.realtime.session.response import Response, SessionServices
from relay.realtime.session.state import (
    TIME_EPSILON_S,
    AudioQueued,
    Dtmf,
    FirstFrameSent,
    InboxMessage,
    MarkEchoed,
    Recognition,
    RecognizerLost,
    RecognizerReopened,
    ResponseDone,
    ResponseKind,
    ResponseOutcome,
    StreamBegan,
    StreamEnded,
    TurnState,
)

log = logging.getLogger(__name__)

HANGUP_CONFIRM_S = 5.0
"""After requesting hangup, how long to wait for the carrier's stop before ending anyway."""

_MAX_CASCADE = 8


class Controller:
    def __init__(
        self,
        services: SessionServices,
        *,
        inbox: asyncio.Queue[InboxMessage],
        recognizer: RecognizerLink,
        transport_stopped: asyncio.Event,
        task_group: asyncio.TaskGroup,
    ) -> None:
        self._s = services
        self._deps = services.deps
        self._context = services.context
        self._config = services.config
        self._inbox = inbox
        self._recognizer = recognizer
        self._transport: MediaTransport = services.deps.transport
        self._transport_stopped = transport_stopped
        self._tg = task_group
        self._loop = asyncio.get_running_loop()

        self.state = TurnState.LISTENING
        self.call: CallInfo | None = None
        self.started_at: float | None = None
        self.stop_reason: StopReason = StopReason.TRANSPORT_LOST
        self.user_turns = 0
        self.interruptions = 0
        self.provider_failure = False
        self.ended_by: EndCause | None = None

        self._began = False
        self._acc = TurnAccumulator()
        self._candidate: BargeInCandidate | None = None
        self._active: Response | None = None
        self._active_task: asyncio.Task[None] | None = None
        self._spec: Response | None = None
        self._spec_task: asyncio.Task[None] | None = None
        self._spec_norm = ""
        self._spec_tried = ""
        self._response_ids = 0
        self._turn_counter = 0
        self._spoken_guidance: set[str] = set()
        self._last_assistant_heard = ""
        self._max_deadline: float | None = None
        self._playback_deadline: float | None = None
        self._hangup_deadline: float | None = None
        self._closing = False
        self._hanging_up = False
        self._fallback_after_active = False
        self._wakes: list[float] = []

    # -- main loop

    def _now(self) -> float:
        return self._loop.time()

    @property
    def ended(self) -> bool:
        return self.state is TurnState.ENDED

    async def run(self) -> None:
        while not self.ended:
            message = await self._next_message()
            if message is not None:
                await self._handle(message)
            if not self.ended:
                await self._evaluate()

    async def _next_message(self) -> InboxMessage | None:
        if not self._inbox.empty():
            return self._inbox.get_nowait()
        deadline = min(self._wakes) if self._wakes else None
        if deadline is None:
            return await self._inbox.get()
        try:
            async with asyncio.timeout_at(deadline):
                return await self._inbox.get()
        except TimeoutError:
            return None

    async def _handle(self, message: InboxMessage) -> None:
        match message:
            case StreamBegan(call=call):
                await self._on_began(call)
            case StreamEnded(reason=reason, detail=detail):
                await self._shutdown(reason, detail)
            case Recognition(event=event):
                await self._on_recognition(event)
            case RecognizerReopened():
                self._acc.on_provider_reset()
            case RecognizerLost(detail=detail):
                await self._on_recognizer_lost(detail)
            case Dtmf(digit=digit):
                await self._on_dtmf(digit)
            case MarkEchoed():
                await self._check_played_out()
            case FirstFrameSent(seq=seq, at=at):
                active = self._active
                if (
                    active is not None
                    and active.first_audio_sent_at is None
                    and active.is_model_utterance(seq)
                ):
                    active.first_audio_sent_at = at
            case AudioQueued(response_id=response_id):
                if (
                    self._active is not None
                    and self._active.id == response_id
                    and self.state is TurnState.THINKING
                ):
                    self.state = TurnState.SPEAKING
            case ResponseDone():
                await self._on_response_done(message)

    async def _evaluate(self) -> None:
        wakes: list[float] = []
        for _ in range(_MAX_CASCADE):
            wakes = []
            if not await self._evaluate_once(wakes):
                break
            if self.state is TurnState.ENDED:
                break
        self._wakes = wakes

    async def _evaluate_once(self, wakes: list[float]) -> bool:
        if not self._began or self.state is TurnState.ENDED:
            return False
        now = self._now()
        if self._hangup_deadline is not None:
            if now + TIME_EPSILON_S >= self._hangup_deadline:
                await self._shutdown(StopReason.LOCAL_HANGUP, "carrier did not confirm hangup")
                return True
            wakes.append(self._hangup_deadline)
        if self._max_deadline is not None and not self._closing:
            if now + TIME_EPSILON_S >= self._max_deadline:
                await self._close_for_max_duration()
                return True
            wakes.append(self._max_deadline)
        if self.state is TurnState.LISTENING:
            if self._closing or self._hanging_up:
                return False
            decision = decide(self._acc, now, self._config.endpointing)
            if decision.withdraw_provider_end:
                self._acc.provider_end_at = None
            if decision.reason is not None:
                await self._commit_user_turn(decision.reason)
                return True
            if decision.wake_at is not None:
                wakes.append(decision.wake_at)
            wake = self._maybe_speculate(now)
            if wake is not None:
                wakes.append(wake)
            return False
        active = self._active
        if active is None or self.state not in (TurnState.THINKING, TurnState.SPEAKING):
            return False
        candidate = self._candidate
        if candidate is not None:
            barge_in = self._config.barge_in
            barge = evaluate(candidate, now, active.playing_text(), barge_in)
            if barge_in.enabled and active.interruptible_now():
                if barge.verdict is Verdict.CONFIRM:
                    await self._interrupt()
                    return True
                if barge.wake_at is not None:
                    wakes.append(barge.wake_at)
            # Speech that has gone quiet for max_silence_ms has ended even if the provider
            # never said so (silence mode, or a missed end-of-turn).
            last = self._acc.last_activity
            if last is not None:
                quiet_at = last + self._config.endpointing.max_silence_ms / 1000.0
                if now + TIME_EPSILON_S >= quiet_at:
                    self._settle_candidate(barge.verdict)
                else:
                    wakes.append(quiet_at)
        if active.done and self._playback_deadline is not None:
            if now + TIME_EPSILON_S >= self._playback_deadline:
                log.warning("playback.unconfirmed", extra={"response": active.id})
                await self._finish_active()
                return True
            wakes.append(self._playback_deadline)
        return False

    # -- inputs

    async def _on_began(self, call: CallInfo) -> None:
        if self._began:
            return
        self._began = True
        self.call = call
        now = self._now()
        self.started_at = now
        self._max_deadline = now + self._config.max_call_s
        await self._s.emit(CallConnected(call, self._deps.clock.now()))
        greeting = self._context.greeting
        if greeting.strip():
            self._activate(self._new_response(ResponseKind.GREETING, fixed_text=greeting))

    async def _on_recognition(self, event: SpeechStarted | TranscriptUpdate | EndOfTurn) -> None:
        now = self._now()
        talking_over = self.state in (TurnState.THINKING, TurnState.SPEAKING)
        if isinstance(event, SpeechStarted):
            self._acc.on_speech_started(now)
            if talking_over:
                self._touch_candidate(now)
            return
        if isinstance(event, TranscriptUpdate):
            changed = self._acc.on_update(event, now)
        else:
            mode = self._config.endpointing.mode
            changed = self._acc.on_end_of_turn(event, now, track_provider=mode != "silence")
        if talking_over:
            if changed or self._candidate is not None:
                self._touch_candidate(now)
            if isinstance(event, EndOfTurn):
                await self._candidate_turn_ended(now)
        elif changed and self._spec is not None and compact(self._acc.text) != self._spec_norm:
            await self._abort_speculation()

    def _touch_candidate(self, now: float) -> None:
        if self._active is None:
            return
        if self._candidate is None:
            started = self._acc.speech_started_at
            self._candidate = BargeInCandidate(started if started is not None else now)
        self._candidate.text = self._acc.text

    async def _candidate_turn_ended(self, now: float) -> None:
        """The provider says the caller stopped talking over us. Confirm now, or drop the
        speech if it was only a backchannel or our own echo; anything else stays in the
        accumulator and is endpointed once the agent stops speaking."""
        active, candidate = self._active, self._candidate
        if active is None or candidate is None:
            return
        verdict = evaluate(candidate, now, active.playing_text(), self._config.barge_in).verdict
        if (
            verdict is Verdict.CONFIRM
            and self._config.barge_in.enabled
            and active.interruptible_now()
        ):
            await self._interrupt()
            return
        self._settle_candidate(verdict)

    def _settle_candidate(self, verdict: Verdict) -> None:
        """The caller's speech over us ended without interrupting. Backchannels and echo are
        discarded; real speech (said over uninterruptible guidance, or short of the barge-in
        thresholds) stays in the accumulator and is endpointed once the agent is done. The
        candidate itself ends so old speech cannot interrupt later audio."""
        if verdict in (Verdict.BACKCHANNEL, Verdict.ECHO):
            self._drop_candidate_speech(verdict)
        else:
            self._candidate = None

    def _drop_candidate_speech(self, verdict: Verdict) -> None:
        if verdict is Verdict.BACKCHANNEL:
            self._s.metrics.count(names.M_BACKCHANNELS_IGNORED)
        log.debug("barge_in.ignored", extra={"verdict": verdict.value})
        self._acc.discard()
        self._candidate = None

    async def _on_dtmf(self, digit: str) -> None:
        if (
            self.state is TurnState.LISTENING
            and self._began
            and not self._closing
            and not self._hanging_up
            and self._last_assistant_heard.rstrip().endswith("?")
        ):
            await self._commit_user_turn(EndpointReason.DTMF, extra=digit)
        else:
            log.debug("dtmf.ignored", extra={"state": self.state.value})

    async def _on_recognizer_lost(self, detail: str) -> None:
        log.warning("recognizer.lost", extra={"detail": detail})
        if self._closing or self._hanging_up or self.state is TurnState.ENDED:
            return
        self._closing = True
        self.provider_failure = True
        self._ended_by("recognizer_failure")
        await self._abort_speculation()
        if self._active is not None:
            await self._cut_active(cause="recognizer_failure", follow_up=False)
        await self._speak_then_hangup(self._context.fallback_utterance, ResponseKind.FALLBACK)

    async def _on_response_done(self, message: ResponseDone) -> None:
        active = self._active
        if active is None or active.id != message.response_id:
            return
        if message.outcome is ResponseOutcome.SYNTH_FAILED:
            self._s.synth.report_failure(message.detail)
            await self._cut_active(cause="synthesis_failure", follow_up=False)
            if active.then_hangup or self._s.synth.dead:
                # No audio is possible (or the call was ending anyway).
                if self._s.synth.dead:
                    self.provider_failure = True
                    self._ended_by("synthesizer_failure")
                await self._hangup()
            else:
                self.state = TurnState.LISTENING
            return
        if message.outcome is ResponseOutcome.DIALOGUE_FAILED:
            log.warning("dialogue.failed", extra={"detail": message.detail})
            self._fallback_after_active = True
            self.provider_failure = True
            self._ended_by("dialogue_failure")
        drain_at = self._s.pacer.estimated_drain_at()
        self._playback_deadline = drain_at + self._config.marks.reconcile_timeout_ms / 1000.0
        await self._check_played_out()

    async def _check_played_out(self) -> None:
        active = self._active
        if active is not None and active.done and active.played_out():
            await self._finish_active()

    # -- user turns

    def _next_turn_id(self) -> str:
        self._turn_counter += 1
        return f"{self._context.conversation_id}:{self._turn_counter}"

    async def _commit_user_turn(self, reason: EndpointReason, extra: str = "") -> None:
        now = self._now()
        text = join_text(self._acc.text, extra)
        if len(text) < max(1, self._config.endpointing.min_chars):
            self._acc.discard()
            return
        confidence = self._acc.confidence
        self._acc.discard()
        self._candidate = None
        await self._recognizer.finalize()
        user_turn_id = self._next_turn_id()
        self.user_turns += 1
        self._s.metrics.count(names.M_TURNS, attributes={names.ATTR_ENDPOINT_REASON: reason.value})
        await self._s.emit(
            UserTurnCommitted(user_turn_id, text, reason, self._deps.clock.now(), confidence)
        )
        self._s.history.add_user_text(text)

        assessment = self._deps.safety(text)
        guidance: SpokenGuidance | None = None
        if assessment.is_emergency:
            key = assessment.guidance_key
            if key is not None and key not in self._spoken_guidance:
                guidance = self._context.guidance.get(key)
                if guidance is not None:
                    self._spoken_guidance.add(key)
            await self._s.emit(
                SafetyTriggered(
                    user_turn_id, assessment, guidance is not None, self._deps.clock.now()
                )
            )

        spec = self._spec
        if (
            spec is not None
            and guidance is None
            and spec.adoptable
            and compact(text) == self._spec_norm
        ):
            self._spec, task = None, self._spec_task
            self._spec_task = None
            spec.adopt(turn_id=self._next_turn_id(), user_turn_id=user_turn_id, endpoint_at=now)
            log.debug("speculation.adopted", extra={"response": spec.id})
            self._activate(spec, task)
            return
        await self._abort_speculation()
        response = self._new_response(ResponseKind.DIALOGUE, guidance=guidance)
        response.user_turn_id = user_turn_id
        response.endpoint_at = now
        self._activate(response)

    # -- speculation

    def _maybe_speculate(self, now: float) -> float | None:
        cfg = self._config.speculation
        if not cfg.enabled or self._spec is not None or self._active is not None:
            return None
        text = self._acc.text
        last_change = self._acc.last_change
        if not text or last_change is None:
            return None
        due = last_change + cfg.stable_ms / 1000.0
        if now + TIME_EPSILON_S < due:
            return due
        norm = compact(text)
        if not norm or norm == self._spec_tried or self._s.history.has_unresolved():
            return None
        self._response_ids += 1
        response = Response(
            self._s,
            response_id=self._response_ids,
            kind=ResponseKind.DIALOGUE,
            turn_id=None,
            speculative_messages=self._s.history.preview_with_user(text),
        )
        self._spec = response
        self._spec_norm = norm
        self._spec_tried = norm
        self._spec_task = self._tg.create_task(response.run(), name=f"speculation:{response.id}")
        log.debug("speculation.started", extra={"response": response.id})
        return None

    async def _abort_speculation(self) -> None:
        task = self._spec_task
        self._spec = None
        self._spec_task = None
        if task is not None:
            task.cancel()
            await asyncio.wait([task])
            log.debug("speculation.aborted")

    # -- responses

    def _new_response(
        self,
        kind: ResponseKind,
        *,
        fixed_text: str | None = None,
        interruptible: bool = True,
        guidance: SpokenGuidance | None = None,
        then_hangup: bool = False,
    ) -> Response:
        self._response_ids += 1
        return Response(
            self._s,
            response_id=self._response_ids,
            kind=kind,
            turn_id=self._next_turn_id(),
            fixed_text=fixed_text,
            interruptible=interruptible,
            guidance=guidance,
            then_hangup=then_hangup,
        )

    def _activate(self, response: Response, task: asyncio.Task[None] | None = None) -> None:
        self._active = response
        self._active_task = task or self._tg.create_task(
            response.run(), name=f"response:{response.id}"
        )
        self._playback_deadline = None
        self._candidate = None
        self.state = TurnState.THINKING

    async def _interrupt(self) -> None:
        self.interruptions += 1
        self._s.metrics.count(names.M_BARGE_INS)
        log.debug("barge_in.confirmed")
        await self._cut_active(cause="barge_in", follow_up=True)

    async def _cut_active(self, *, cause: str, follow_up: bool) -> None:
        """Stop the active response in the order the design requires: gate the model,
        cancel synthesis, flush the pacer, clear the carrier, then let the response scope
        unwind and reconcile what was heard."""
        response, task = self._active, self._active_task
        assert response is not None
        confirmed_at = self._now()
        self.state = TurnState.INTERRUPTED
        attributes = {
            names.ATTR_CONVERSATION_ID: self._context.conversation_id,
            names.ATTR_OUTCOME: cause,
        }
        with tracer().start_as_current_span(names.SPAN_VOICE_INTERRUPT, attributes=attributes):
            response.gate()
            log.debug("interrupt.llm_gated")
            await response.cancel_synthesis()
            log.debug("interrupt.tts_cancelled")
            dropped = self._s.pacer.flush(floor=self._s.seq_counter)
            log.debug("interrupt.pacer_flushed", extra={"frames_dropped": dropped})
            seqs = [u.seq for u in response.utterances]
            if (
                any(self._s.pacer.frames_sent(seq) for seq in seqs)
                and not self._transport_stopped.is_set()
            ):
                clear_at = self._now()
                self._s.ledger.note_clear_sent(seqs, at=clear_at)
                with contextlib.suppress(TransportClosed):
                    await self._transport.clear()
                log.debug("interrupt.cleared")
                if cause == "barge_in":
                    self._s.metrics.latency(
                        names.M_BARGE_IN_TO_CLEAR, (clear_at - confirmed_at) * 1000.0
                    )
            if task is not None:
                task.cancel()
                await asyncio.wait([task])
            log.debug("interrupt.response_settled")
            await self._drain_echoes(seqs)
        await self._finish_active(interrupted=True, follow_up=follow_up)

    async def _drain_echoes(self, seqs: list[int]) -> None:
        ledger = self._s.ledger
        start = self._now()
        deadline = start + self._config.marks.reconcile_timeout_ms / 1000.0
        while any(ledger.outstanding(seq) for seq in seqs) and not self._transport_stopped.is_set():
            ledger.changed.clear()
            try:
                async with asyncio.timeout_at(deadline):
                    await ledger.changed.wait()
            except TimeoutError:
                break
        self._s.metrics.latency(names.M_RECONCILE_WAIT, (self._now() - start) * 1000.0)

    async def _finish_active(self, *, interrupted: bool = False, follow_up: bool = True) -> None:
        response = self._active
        assert response is not None
        self._active = None
        self._active_task = None
        self._playback_deadline = None
        reconciled = response.reconcile()
        for parts, results in reconciled.segments:
            self._s.history.add_assistant(parts, results)
        now_wall = self._deps.clock.now()
        assert response.turn_id is not None
        for record in reconciled.cancelled_tools:
            if record.task is not None:
                await self._s.emit(
                    ToolFinished(response.turn_id, record.call, None, True, now_wall)
                )
        if reconciled.generated_text:
            await self._s.emit(
                AssistantTurnCommitted(
                    response.turn_id,
                    reconciled.generated_text,
                    reconciled.heard_text,
                    interrupted,
                    now_wall,
                )
            )
        if reconciled.heard_text:
            self._last_assistant_heard = reconciled.heard_text
        log.debug("interrupt.reconciled" if interrupted else "response.reconciled")
        await self._emit_latency(response)
        candidate = self._candidate
        self._candidate = None
        if candidate is not None:
            spoken = " ".join(u.text for u in response.utterances)
            verdict = evaluate(candidate, self._now(), spoken, self._config.barge_in).verdict
            if verdict in (Verdict.BACKCHANNEL, Verdict.ECHO) and not interrupted:
                self._drop_candidate_speech(verdict)
        if not follow_up or self.state is TurnState.ENDED:
            return
        if response.then_hangup:
            await self._hangup()
            return
        if self._fallback_after_active:
            self._fallback_after_active = False
            self._closing = True
            await self._speak_then_hangup(self._context.fallback_utterance, ResponseKind.FALLBACK)
            return
        self.state = TurnState.LISTENING

    async def _emit_latency(self, response: Response) -> None:
        if (
            response.kind is not ResponseKind.DIALOGUE
            or response.user_turn_id is None
            or response.endpoint_at is None
        ):
            return
        endpoint = response.endpoint_at
        token = response.first_token_at
        audio = response.first_audio_sent_at
        to_token = max(0.0, token - endpoint) * 1000.0 if token is not None else None
        to_audio = max(0.0, audio - endpoint) * 1000.0 if audio is not None else None
        token_to_audio = (
            max(0.0, audio - max(token, endpoint)) * 1000.0
            if token is not None and audio is not None
            else None
        )
        hit = response.speculative
        await self._s.emit(
            TurnLatency(response.user_turn_id, to_token, to_audio, token_to_audio, hit)
        )
        attributes = {names.ATTR_SPECULATIVE_HIT: hit}
        for name, value in (
            (names.M_ENDPOINT_TO_FIRST_TOKEN, to_token),
            (names.M_ENDPOINT_TO_FIRST_AUDIO, to_audio),
            (names.M_FIRST_TOKEN_TO_FIRST_AUDIO, token_to_audio),
        ):
            if value is not None:
                self._s.metrics.latency(name, value, attributes)

    async def _speak_then_hangup(self, text: str, kind: ResponseKind) -> None:
        if not text.strip() or self._s.synth.dead:
            await self._hangup()
            return
        self._activate(
            self._new_response(kind, fixed_text=text, interruptible=False, then_hangup=True)
        )

    def _ended_by(self, cause: EndCause) -> None:
        if self.ended_by is None:
            self.ended_by = cause

    async def _close_for_max_duration(self) -> None:
        log.info("call.max_duration")
        self._ended_by("max_duration")
        self._closing = True
        self._fallback_after_active = False
        await self._abort_speculation()
        if self._active is not None:
            hangup_pending = self._active.then_hangup
            await self._cut_active(cause="max_duration", follow_up=False)
            if hangup_pending:
                await self._hangup()
                return
        if self._hanging_up:
            return
        await self._speak_then_hangup(self._context.closing_utterance, ResponseKind.CLOSING)

    async def _hangup(self) -> None:
        if self._hanging_up:
            return
        self._hanging_up = True
        self._closing = True
        await self._abort_speculation()
        if self._active is None:
            self.state = TurnState.LISTENING
        try:
            await self._transport.hangup()
        except Exception as exc:  # a failed hangup must still end the session
            log.warning("transport.hangup_failed", extra={"error": repr(exc)})
        self._hangup_deadline = self._now() + HANGUP_CONFIRM_S

    async def _shutdown(self, reason: StopReason, detail: str) -> None:
        if self.state is TurnState.ENDED:
            return
        self.state = TurnState.ENDED
        self.stop_reason = reason
        await self._abort_speculation()
        response, task = self._active, self._active_task
        if response is not None:
            response.gate()
            await response.cancel_synthesis()
            self._s.pacer.flush(floor=self._s.seq_counter)
            if task is not None:
                task.cancel()
                await asyncio.wait([task])
        drained = await self._s.commit.drain()
        now_wall = self._deps.clock.now()
        for call, turn_id in drained.cancelled:
            await self._s.emit(ToolFinished(turn_id, call, None, True, now_wall))
        if response is not None:
            await self._finish_active(interrupted=not response.played_out(), follow_up=False)
        await self._s.emit(
            CallDisconnected(
                reason,
                self._deps.clock.now(),
                detail,
                provider_failure=self.provider_failure,
                ended_by=self.ended_by,
            )
        )
