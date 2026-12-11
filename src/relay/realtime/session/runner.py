"""``VoiceSession``: builds and owns the per-call task tree.

::

    VoiceSession.run()                      one TaskGroup; returns after every task finished
     |- observer_pump     bounded queue -> SessionObserver.on_event, sequential
     |- commit_group      session-scoped TaskGroup for side-effecting tool calls
     |- synthesizer       the call's single TTS connection (reopened once)
     |- recognizer        STT stream + bounded inbound-audio buffer (reopened once)
     |- pacer             20 ms cadence, outbound queue -> transport
     |- transport_reader  carrier events -> recognizer | mark ledger | controller inbox
     '- controller        (runs in this task) the only mutator of turn state; creates
                          one response scope task at a time, plus a speculative one

The engine touches the outside world only through ``VoiceSessionDependencies``.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging

from relay.dialogue.types import validate_history
from relay.domain.enums import Channel
from relay.domain.errors import ConfigurationError
from relay.observability import names
from relay.observability.instruments import tracer
from relay.realtime.contracts import (
    SessionEvent,
    SessionObserver,
    SessionReport,
    VoiceSessionConfig,
    VoiceSessionContext,
    VoiceSessionDependencies,
)
from relay.realtime.protocols import (
    DtmfReceived,
    InboundAudio,
    MarkAcknowledged,
    MediaTransport,
    StopReason,
    StreamStarted,
    StreamStopped,
)
from relay.realtime.session.controller import Controller
from relay.realtime.session.endpointing import ENDPOINTING_MODES
from relay.realtime.session.history import ConversationHistory
from relay.realtime.session.marks import MarkLedger
from relay.realtime.session.metrics import OtelVoiceMetrics, VoiceMetrics
from relay.realtime.session.pacer import Pacer
from relay.realtime.session.providers import RecognizerLink, SynthLink, closing_iter
from relay.realtime.session.response import SessionServices
from relay.realtime.session.state import (
    Dtmf,
    FirstFrameSent,
    InboxMessage,
    MarkEchoed,
    StreamBegan,
    StreamEnded,
)
from relay.realtime.session.tools import CommitGroup

log = logging.getLogger(__name__)

OBSERVER_QUEUE_SIZE = 256


def check_config(config: VoiceSessionConfig) -> None:
    problems: list[str] = []
    if config.endpointing.mode not in ENDPOINTING_MODES:
        problems.append(f"endpointing.mode must be one of {', '.join(ENDPOINTING_MODES)}")
    if config.pacing.frame_ms <= 0 or config.pacing.max_buffer_ms < config.pacing.frame_ms:
        problems.append("pacing.frame_ms must be positive and not exceed pacing.max_buffer_ms")
    if config.pacing.lead_ms < 0 or config.pacing.prefill_ms < 0:
        problems.append("pacing.lead_ms and pacing.prefill_ms must not be negative")
    if config.marks.min_interval_ms < 0 or config.marks.reconcile_timeout_ms < 0:
        problems.append("marks intervals must not be negative")
    if config.max_call_s <= 0 or config.max_tool_rounds < 0 or config.tool_drain_timeout_s < 0:
        problems.append("max_call_s must be positive; tool limits must not be negative")
    if not 0.0 < config.barge_in.echo_similarity <= 1.0:
        problems.append("barge_in.echo_similarity must be in (0, 1]")
    if problems:
        raise ConfigurationError("voice_session", problems)


class ObserverPump:
    """Delivers events to the observer in order, one at a time. ``emit`` blocks only when
    the queue is full, which slows bookkeeping (controller, tools) and never the pacer.
    Observer failures are logged and do not end the call."""

    def __init__(self, observer: SessionObserver, *, maxsize: int = OBSERVER_QUEUE_SIZE) -> None:
        self._observer = observer
        self._queue: asyncio.Queue[SessionEvent | None] = asyncio.Queue(maxsize)

    async def emit(self, event: SessionEvent) -> None:
        await self._queue.put(event)

    async def close(self) -> None:
        await self._queue.put(None)

    async def run(self) -> None:
        while (event := await self._queue.get()) is not None:
            try:
                await self._observer.on_event(event)
            except Exception:
                log.exception("observer.failed", extra={"event": type(event).__name__})


class VoiceSession:
    """Implements ``VoiceSessionRunner``. One instance may run many calls sequentially or
    concurrently; per-call state lives in ``run``."""

    def __init__(self, *, metrics: VoiceMetrics | None = None) -> None:
        self._metrics: VoiceMetrics = metrics if metrics is not None else OtelVoiceMetrics()

    async def run(
        self,
        deps: VoiceSessionDependencies,
        context: VoiceSessionContext,
        config: VoiceSessionConfig,
    ) -> SessionReport:
        check_config(config)
        validate_history(context.history)
        return await _Call(deps, context, config, self._metrics).run()


class _Call:
    def __init__(
        self,
        deps: VoiceSessionDependencies,
        context: VoiceSessionContext,
        config: VoiceSessionConfig,
        metrics: VoiceMetrics,
    ) -> None:
        self._deps = deps
        self._context = context
        self._config = config
        self._metrics = metrics
        self._inbox: asyncio.Queue[InboxMessage] = asyncio.Queue()
        self._transport_stopped = asyncio.Event()
        transport = deps.transport
        call = transport.call
        self._ledger = MarkLedger()
        self._pump = ObserverPump(deps.observer)
        self._recognizer = RecognizerLink(
            deps.recognizer,
            call.inbound_format,
            post=self._inbox.put_nowait,
            metrics=metrics,
            frame_ms=config.pacing.frame_ms,
        )
        self._synth = SynthLink(deps.synthesizer, call.outbound_format, metrics=metrics)
        self._pacer = Pacer(
            transport,
            config.pacing,
            on_first_frame=lambda seq, at: self._inbox.put_nowait(FirstFrameSent(seq, at)),
            on_mark_sent=self._ledger.on_sent,
        )
        self._commit = CommitGroup(deps.tools, emit=self._pump.emit, clock=deps.clock)
        self._services = SessionServices(
            deps=deps,
            context=context,
            config=config,
            fmt=call.outbound_format,
            pacer=self._pacer,
            ledger=self._ledger,
            synth=self._synth,
            commit=self._commit,
            history=ConversationHistory(context.history),
            tool_specs={spec.name: spec for spec in deps.tools.specs(Channel.VOICE)},
            emit=self._pump.emit,
            post=self._inbox.put_nowait,
            metrics=metrics,
        )

    async def run(self) -> SessionReport:
        loop = asyncio.get_running_loop()
        started = loop.time()
        transport = self._deps.transport
        attributes = {
            names.ATTR_CONVERSATION_ID: self._context.conversation_id,
            names.ATTR_CARRIER: transport.carrier,
        }
        self._metrics.gauge_delta(names.M_ACTIVE_SESSIONS, 1)
        controller: Controller | None = None
        try:
            with tracer().start_as_current_span(names.SPAN_VOICE_SESSION, attributes=attributes):
                async with asyncio.TaskGroup() as tg:
                    pump = tg.create_task(self._pump.run(), name="observer_pump")
                    commit = tg.create_task(
                        self._commit.run(self._config.tool_drain_timeout_s), name="commit_group"
                    )
                    synth = tg.create_task(self._synth.run(), name="synthesizer")
                    recognizer = tg.create_task(self._recognizer.run(), name="recognizer")
                    pacer = tg.create_task(self._pacer.run(), name="pacer")
                    reader = tg.create_task(
                        self._read_transport(transport), name="transport_reader"
                    )
                    await self._commit.wait_ready()
                    controller = Controller(
                        self._services,
                        inbox=self._inbox,
                        recognizer=self._recognizer,
                        transport_stopped=self._transport_stopped,
                        task_group=tg,
                    )
                    await controller.run()
                    # The controller has emitted CallDisconnected; release everything else.
                    await self._commit.drain()
                    self._pacer.stop()
                    self._synth.close()
                    recognizer.cancel()
                    if not reader.done():
                        reader.cancel()
                    await asyncio.wait([commit, synth, recognizer, pacer, reader])
                    await self._pump.close()
                    await pump
        finally:
            with contextlib.suppress(Exception):
                await transport.close()
            self._metrics.gauge_delta(names.M_ACTIVE_SESSIONS, -1)
        assert controller is not None
        return SessionReport(
            call=controller.call,
            stop_reason=controller.stop_reason,
            turns=controller.user_turns,
            interruptions=controller.interruptions,
            duration_s=loop.time() - started,
            provider_failure=controller.provider_failure,
            ended_by=controller.ended_by,
        )

    async def _read_transport(self, transport: MediaTransport) -> None:
        post = self._inbox.put_nowait
        try:
            async with closing_iter(transport.events()) as events:
                async for event in events:
                    if isinstance(event, InboundAudio):
                        self._recognizer.feed(event.frame)
                    elif isinstance(event, MarkAcknowledged):
                        self._ledger.on_echo(event.name)
                        post(MarkEchoed(event.name))
                    elif isinstance(event, StreamStarted):
                        post(StreamBegan(event.call))
                    elif isinstance(event, DtmfReceived):
                        post(Dtmf(event.digit))
                    elif isinstance(event, StreamStopped):
                        self._stopped()
                        post(StreamEnded(event.reason, event.detail))
                        return
            detail = "event stream ended without a stop event"
        except Exception as exc:  # any transport failure ends the call, never the process
            detail = f"transport failed: {exc!r}"
        self._stopped()
        post(StreamEnded(StopReason.TRANSPORT_LOST, detail))

    def _stopped(self) -> None:
        self._transport_stopped.set()
        self._ledger.changed.set()  # wake a reconcile drain waiting for echoes
