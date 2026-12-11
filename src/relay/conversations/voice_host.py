"""Voice call host: glues carrier routes, the voice engine and persistence.

``admit`` runs inside the carrier's webhook timeout: it maps the dialled number to a
portfolio (``channel_endpoints``), checks the voice capability and this replica's concurrency
limit, and records a ``call_sessions`` row. The row id travels to the media WebSocket as a
stream parameter; nothing else (no personal data) does. A rejection carries honest wording
the carrier speaks before hanging up.

``run_call`` owns the call once media is connected. It first claims the session row for
the stream (``stream_id`` set exactly once, on an open session for the same carrier call);
a stream that loses the claim -- a second stream for a live session, a replayed or forged
session id, a session already ended -- is closed without touching the call itself (no REST
hangup: the stream's identifiers are not proof that we own the call). After the claim it
resolves identity, conversation, context, system prompt and session wording; runs the
engine and persists every ``SessionEvent`` as a conversation event through ``CallObserver``
(event ids derived from the call session and turn ids, so a replayed event is a no-op).
Safety events go to the ``SafetyEscalator``. When the call ends the session row is closed
with metrics, ``call.ended`` is appended, and one follow-up SMS is enqueued with key
``derive_key("followup", call_session_id)`` if the call dropped (``transport_lost``), ended
because a provider failed, or hit the maximum call duration (whose closing line promises a
text). ``reap_stale_calls`` closes sessions whose host died mid-call and sends the dropped-
call follow-up (same key: at most one).
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from relay.config.capabilities import CapabilityStatus
from relay.config.settings import VoiceSettings
from relay.conversations.context import PgContextAssembler
from relay.conversations.escalation import Detection, SafetyEscalator
from relay.conversations.events import (
    AssistantUtterance,
    CallEnded,
    CallStarted,
    IdentityResolved,
    MessageQueued,
    NewEvent,
    ToolCalled,
    ToolCompleted,
    UserUtterance,
)
from relay.conversations.identity import normalize_phone
from relay.conversations.policy_cache import ActivePolicyCache
from relay.conversations.protocols import (
    ConversationRecord,
    IdentityResolution,
    IdentityResolver,
    ResolutionStatus,
    SystemPromptBuilder,
)
from relay.conversations.store import PgConversationStore, derive_event_id
from relay.dialogue.protocols import DialogueModel, ToolExecutor
from relay.domain.clock import Clock, LoopClock, SystemClock
from relay.domain.enums import ActorKind, Channel, ContactKind, OutboxChannel
from relay.domain.errors import NotFound
from relay.domain.ids import derive_key, new_uuid7
from relay.domain.refs import Actor
from relay.integrations.delivery.protocol import NewOutboxMessage, SmsPayload
from relay.policy.model import Policy
from relay.policy.safety import SafetyAssessment, evaluate_safety
from relay.policy.store import PolicyVersion
from relay.realtime.contracts import (
    AssistantTurnCommitted,
    CallAdmission,
    CallConnected,
    CallDisconnected,
    CarrierCallEnded,
    IncomingCall,
    SafetyTriggered,
    SessionEvent,
    SessionReport,
    SpokenGuidance,
    ToolFinished,
    ToolStarted,
    TurnLatency,
    UserTurnCommitted,
    VoiceSessionConfig,
    VoiceSessionContext,
    VoiceSessionDependencies,
    VoiceSessionRunner,
)
from relay.realtime.protocols import MediaTransport, SpeechRecognizer, SpeechSynthesizer, StopReason
from relay.storage.db import Connection, Database
from relay.storage.notify import Change, ChangeKind, notify_change
from relay.storage.outbox import enqueue

log = logging.getLogger(__name__)

CALL_SESSION_PARAMETER = "call_session_id"
SUPPORTED_CARRIERS = frozenset({"twilio", "telnyx"})

MSG_NOT_IN_SERVICE = "Sorry, this number is not set up to take calls. Goodbye."
MSG_UNAVAILABLE = (
    "Sorry, our phone assistant is unavailable right now. Please send us a text message "
    "or call back later. Goodbye."
)
MSG_BUSY = (
    "All of our lines are busy right now. Please call back in a few minutes, or send us a "
    "text message. Goodbye."
)

_HOST = Actor.system("voice-host")
_ENGINE = Actor(ActorKind.AGENT, "voice-agent", "voice agent")


@dataclass(frozen=True, slots=True)
class CallScope:
    """What a per-call tool executor is bound to."""

    portfolio_id: uuid.UUID
    conversation_id: uuid.UUID
    call_session_id: uuid.UUID
    party_id: uuid.UUID | None
    policy: PolicyVersion


@dataclass(frozen=True, slots=True)
class VoiceProviders:
    """Factories for per-call provider objects (the engine opens their connections)."""

    recognizer: Callable[[], SpeechRecognizer]
    synthesizer: Callable[[], SpeechSynthesizer]
    model: DialogueModel
    tools: Callable[[CallScope], ToolExecutor]


@dataclass(frozen=True, slots=True)
class SessionWording:
    """Host-authored lines spoken without the model. ``{org}`` is the organisation name."""

    fallback_with_text: str = (
        "I'm sorry, I'm having trouble on this line. {org} will text you at this number "
        "so we can continue."
    )
    fallback_without_text: str = (
        "I'm sorry, I'm having trouble on this line. Please call {org} back or send us a "
        "text message."
    )
    closing_with_text: str = (
        "We've reached the time limit for this call. Thank you for calling {org}; we'll "
        "follow up by text."
    )
    closing_without_text: str = (
        "We've reached the time limit for this call. Thank you for calling {org}. Goodbye."
    )
    follow_up_sms: str = (
        "This is {agent} from {org}. It looks like our call was cut off. Reply to this "
        "message to continue where we left off."
    )
    time_limit_sms: str = (
        "This is {agent} from {org}. We reached the time limit for our call. Reply to this "
        "message to continue where we left off."
    )


def _org(policy: Policy) -> str:
    return policy.conversation.organization_name


async def _queue_follow_up(
    conn: Connection,
    store: PgConversationStore,
    *,
    portfolio_id: uuid.UUID,
    conversation_id: uuid.UUID,
    call_session_id: uuid.UUID,
    caller: str,
    our_number: str | None,
    policy: Policy,
    template: str,
    purpose: str,
    at: datetime,
) -> bool:
    body = template.format(org=_org(policy), agent=policy.conversation.agent_name)
    sender = our_number if our_number and normalize_phone(our_number) == our_number else None
    result = await enqueue(
        conn,
        NewOutboxMessage(
            portfolio_id=portfolio_id,
            idempotency_key=derive_key("followup", call_session_id),
            channel=OutboxChannel.SMS,
            recipient=caller,
            payload=SmsPayload(to=caller, body=body, from_number=sender),
            conversation_id=conversation_id,
        ),
    )
    await store.append_in(
        conn,
        conversation_id,
        [
            NewEvent(
                event_id=derive_event_id(call_session_id, "followup"),
                channel=Channel.SMS,
                actor=_HOST,
                occurred_at=at,
                payload=MessageQueued(
                    outbox_id=result.id,
                    channel=Channel.SMS,
                    recipient=caller,
                    body=body,
                    purpose=purpose,
                ),
            )
        ],
    )
    return result.created


# --- observer -------------------------------------------------------------------------------


@dataclass
class CallState:
    call_session_id: uuid.UUID
    conversation_id: uuid.UUID
    portfolio_id: uuid.UUID
    policy: PolicyVersion
    identity: IdentityResolution
    caller: str | None
    our_number: str | None
    fallback_utterance: str
    disconnect: CallDisconnected | None = None
    provider_failure: bool = False
    persist_failures: int = 0
    latencies: dict[str, list[float]] = field(default_factory=dict)
    speculative_hits: int = 0
    assistant_ordinals: dict[str, int] = field(default_factory=dict)


ESCALATION_ATTEMPTS = 3
ESCALATION_RETRY_DELAY_S = 0.5


class CallObserver:
    """``SessionObserver`` that writes session events to the conversation log.

    Persistence failures are logged and counted, never raised into the engine: the call goes
    on, and the event log keeps everything that could be written. A safety escalation that
    fails outright (database error) is retried a few times inside the call before it is
    counted as a failure; one whose workflow report failed has already paged directly, and
    the owed report is recorded in the log and retried by the worker
    (``SafetyEscalator.retry_pending_reports``).
    """

    def __init__(
        self, store: PgConversationStore, escalator: SafetyEscalator, state: CallState
    ) -> None:
        self._store = store
        self._escalator = escalator
        self.state = state

    async def on_event(self, event: SessionEvent) -> None:
        s = self.state
        try:
            new = self._translate(event)
            if new is not None:
                await self._store.append(s.conversation_id, [new])
            if isinstance(event, SafetyTriggered):
                await self._escalate(event)
            if isinstance(event, CallConnected):
                async with self._store.db.acquire() as conn:
                    await conn.execute(
                        "UPDATE call_sessions SET connected_at = COALESCE(connected_at, $2) "
                        "WHERE id = $1",
                        s.call_session_id,
                        event.at,
                    )
        except Exception:
            s.persist_failures += 1
            log.exception(
                "failed to persist voice session event",
                extra={"call_session_id": str(s.call_session_id), "event": type(event).__name__},
            )

    def _translate(self, event: SessionEvent) -> NewEvent | None:
        s = self.state
        sid = s.call_session_id
        if isinstance(event, UserTurnCommitted):
            party = s.identity.party
            actor = (
                Actor(ActorKind.TENANT, str(party.id), party.display_name)
                if party is not None
                else Actor(ActorKind.TENANT, s.caller or "unknown-caller")
            )
            return NewEvent(
                event_id=derive_event_id(sid, "user", event.turn_id),
                channel=Channel.VOICE,
                actor=actor,
                occurred_at=event.at,
                payload=UserUtterance(
                    turn_id=event.turn_id,
                    text=event.text,
                    endpoint_reason=event.reason.value,
                    confidence=event.confidence,
                    call_session_id=sid,
                ),
            )
        if isinstance(event, AssistantTurnCommitted):
            ordinal = s.assistant_ordinals.get(event.turn_id, 0)
            s.assistant_ordinals[event.turn_id] = ordinal + 1
            return NewEvent(
                event_id=derive_event_id(sid, "assistant", event.turn_id, ordinal),
                channel=Channel.VOICE,
                actor=_ENGINE,
                occurred_at=event.at,
                payload=AssistantUtterance(
                    turn_id=event.turn_id,
                    generated_text=event.generated_text,
                    heard_text=event.heard_text,
                    interrupted=event.interrupted,
                    call_session_id=sid,
                ),
            )
        if isinstance(event, ToolStarted):
            return NewEvent(
                event_id=derive_event_id(sid, "tool.called", event.call.call_id),
                channel=Channel.VOICE,
                actor=_ENGINE,
                occurred_at=event.at,
                payload=ToolCalled(
                    turn_id=event.turn_id,
                    call_id=event.call.call_id,
                    name=event.call.name,
                    arguments=dict(event.call.arguments),
                    effect=event.effect.value,
                    idempotency_key=event.idempotency_key,
                ),
            )
        if isinstance(event, ToolFinished):
            result = event.result
            return NewEvent(
                event_id=derive_event_id(sid, "tool.completed", event.call.call_id),
                channel=Channel.VOICE,
                actor=_ENGINE,
                occurred_at=event.at,
                payload=ToolCompleted(
                    turn_id=event.turn_id,
                    call_id=event.call.call_id,
                    name=event.call.name,
                    content=result.content if result is not None else "",
                    is_error=result.is_error if result is not None else False,
                    cancelled=event.cancelled,
                    data=dict(result.data) if result is not None and result.data else None,
                ),
            )
        if isinstance(event, TurnLatency):
            for name, value in (
                ("endpoint_to_first_token_ms", event.endpoint_to_first_token_ms),
                ("endpoint_to_first_audio_ms", event.endpoint_to_first_audio_ms),
                ("first_token_to_first_audio_ms", event.first_token_to_first_audio_ms),
            ):
                if value is not None:
                    s.latencies.setdefault(name, []).append(value)
            s.speculative_hits += int(event.speculative_hit)
            return None
        if isinstance(event, CallDisconnected):
            s.disconnect = event
            s.provider_failure = s.provider_failure or event.provider_failure
            return None
        return None

    async def _escalate(self, event: SafetyTriggered) -> None:
        s = self.state
        if not event.assessment.is_emergency:
            return
        ids = {"call_session_id": str(s.call_session_id), "turn_id": event.turn_id}
        for attempt in range(1, ESCALATION_ATTEMPTS + 1):
            try:
                outcome = await self._escalator.escalate(await self._detection(event))
                break
            except Exception:
                if attempt == ESCALATION_ATTEMPTS:
                    raise
                log.warning("safety escalation failed; retrying", extra=ids, exc_info=True)
                await asyncio.sleep(ESCALATION_RETRY_DELAY_S * attempt)
        if outcome.workflow_error is not None:
            log.error("voice emergency paged directly; maintenance request owed", extra=ids)

    async def _detection(self, event: SafetyTriggered) -> Detection:
        s = self.state
        text = await self._turn_text(event.turn_id)
        return Detection(
            portfolio_id=s.portfolio_id,
            conversation_id=s.conversation_id,
            policy=s.policy.policy,
            policy_version=s.policy.version,
            assessment=event.assessment,
            channel=Channel.VOICE,
            description=text or "Emergency reported by phone.",
            source_key=f"{s.call_session_id}/{event.turn_id}",
            occurred_at=event.at,
            party=s.identity.party,
            occupancy=s.identity.occupancy,
            reporter_address=s.caller,
            reply_from=s.our_number,
            turn_id=event.turn_id,
            guidance_delivered_via=("voice",) if event.guidance_spoken else (),
            trigger_event_id=(
                derive_event_id(s.call_session_id, "user", event.turn_id) if text else None
            ),
        )

    async def _turn_text(self, turn_id: str) -> str | None:
        event_id = derive_event_id(self.state.call_session_id, "user", turn_id)
        async with self._store.db.acquire() as conn:
            payload = await conn.fetchval(
                "SELECT payload FROM conversation_events WHERE event_id = $1", event_id
            )
        return str(payload["text"]) if payload else None


# --- host -----------------------------------------------------------------------------------


class VoiceCallHost:
    def __init__(
        self,
        db: Database,
        store: PgConversationStore,
        identity: IdentityResolver,
        assembler: PgContextAssembler,
        prompt_builder: SystemPromptBuilder,
        policies: ActivePolicyCache,
        escalator: SafetyEscalator,
        runner: VoiceSessionRunner,
        providers: VoiceProviders,
        *,
        settings: VoiceSettings,
        capability: Callable[[], CapabilityStatus],
        session_config: VoiceSessionConfig | None = None,
        wording: SessionWording | None = None,
        max_history_tokens: int = 4000,
        admission_hold: timedelta = timedelta(seconds=30),
        clock: Clock | None = None,
    ) -> None:
        self._db = db
        self._store = store
        self._identity = identity
        self._assembler = assembler
        self._prompts = prompt_builder
        self._policies = policies
        self._escalator = escalator
        self._runner = runner
        self._providers = providers
        self._settings = settings
        self._capability = capability
        self._config = session_config or VoiceSessionConfig()
        self._wording = wording or SessionWording()
        self._max_tokens = max_history_tokens
        self._hold = admission_hold.total_seconds()
        self._clock = clock or SystemClock()
        self._active: set[uuid.UUID] = set()
        self._reserved: dict[uuid.UUID, float] = {}

    @property
    def active_calls(self) -> int:
        return len(self._active)

    # --- admission ----------------------------------------------------------------------

    def _occupancy(self) -> int:
        now = self._clock.monotonic()
        for sid, at in list(self._reserved.items()):
            if now - at > self._hold:
                # Admitted but the carrier never connected media.
                del self._reserved[sid]
        return len(self._active) + len(self._reserved)

    async def admit(self, call: IncomingCall) -> CallAdmission:
        if call.carrier not in SUPPORTED_CARRIERS:
            return CallAdmission(False, reject_message=MSG_NOT_IN_SERVICE)
        if not self._capability().available:
            return CallAdmission(False, reject_message=MSG_UNAVAILABLE)
        if self._occupancy() >= self._settings.max_concurrent_calls:
            return CallAdmission(False, reject_message=MSG_BUSY)
        to_number = normalize_phone(call.to_number) or call.to_number
        from_number = normalize_phone(call.from_number)
        try:
            async with self._db.transaction() as conn:
                portfolio_id = await conn.fetchval(
                    "SELECT portfolio_id FROM channel_endpoints "
                    "WHERE channel = 'voice' AND address = $1",
                    to_number,
                )
                if portfolio_id is None:
                    return CallAdmission(False, reject_message=MSG_NOT_IN_SERVICE)
                # A carrier retrying the webhook gets the same session (unique call id).
                session_id = await conn.fetchval(
                    """
                    INSERT INTO call_sessions (id, portfolio_id, carrier, carrier_call_id,
                                               from_address, to_address, started_at)
                    VALUES ($1, $2, $3, $4, $5, $6, $7)
                    ON CONFLICT (carrier, carrier_call_id)
                        DO UPDATE SET carrier = EXCLUDED.carrier
                    RETURNING id
                    """,
                    new_uuid7(),
                    portfolio_id,
                    call.carrier,
                    call.call_id,
                    from_number or call.from_number,
                    to_number,
                    self._clock.now(),
                )
                await notify_change(conn, Change(ChangeKind.CALL, portfolio_id, str(session_id)))
        except Exception:
            log.exception("call admission failed", extra={"carrier": call.carrier})
            return CallAdmission(False, reject_message=MSG_UNAVAILABLE)
        self._reserved[session_id] = self._clock.monotonic()
        return CallAdmission(True, stream_parameters={CALL_SESSION_PARAMETER: str(session_id)})

    async def on_call_ended(self, event: CarrierCallEnded) -> None:
        """Close the session of a call that ended before its media stream reached this host
        (caller hung up while the stream was being set up, carrier failed to connect it).

        Sessions with a conversation are owned by the host running them (it records how the
        call ended and decides on a follow-up) or, if that host died, by the reaper; the
        carrier's view does not override either. The update is idempotent, so repeated
        deliveries need no separate dedupe record."""
        async with self._db.transaction() as conn:
            row = await conn.fetchrow(
                """
                UPDATE call_sessions SET ended_at = $3, end_reason = $4
                WHERE carrier = $1 AND carrier_call_id = $2
                  AND ended_at IS NULL AND conversation_id IS NULL
                RETURNING id, portfolio_id
                """,
                event.carrier,
                event.call_id,
                self._clock.now(),
                f"carrier:{event.status}"[:100],
            )
            if row is None:
                return
            await notify_change(conn, Change(ChangeKind.CALL, row["portfolio_id"], str(row["id"])))
        # The admission no longer holds a concurrency slot.
        self._reserved.pop(row["id"], None)

    # --- call ---------------------------------------------------------------------------

    async def run_call(self, transport: MediaTransport) -> None:
        call = transport.call
        try:
            session_id = uuid.UUID(call.parameters.get(CALL_SESSION_PARAMETER, ""))
        except ValueError:
            log.warning("media stream without a valid call session parameter")
            await self._refuse(transport)
            return
        if session_id in self._active:
            log.warning(
                "second media stream for a live call session refused",
                extra={"call_session_id": str(session_id)},
            )
            await self._refuse(transport)
            return
        self._active.add(session_id)
        try:
            try:
                row = await self._claim(transport, session_id)
            except Exception:
                log.exception(
                    "claiming the call session failed", extra={"call_session_id": str(session_id)}
                )
                row = None
            if row is None:
                return
            self._reserved.pop(session_id, None)
            try:
                await self._run(transport, session_id, row)
            except Exception:
                # Setup failed before the engine ran (database, policy, identity). End the
                # call rather than leave the caller in silence; the reaper closes the row.
                log.exception("voice call setup failed", extra={"call_session_id": str(session_id)})
                try:
                    await transport.hangup()
                except Exception:
                    log.exception("hangup after setup failure failed")
        finally:
            self._active.discard(session_id)
            try:
                await transport.close()
            except Exception:
                log.exception("closing media transport failed")

    async def _refuse(self, transport: MediaTransport) -> None:
        """Drop a stream that does not own a call session. Only the WebSocket is closed:
        ``hangup`` would end the carrier call the stream merely names."""
        try:
            await transport.close()
        except Exception:
            log.exception("closing a refused media stream failed")

    async def _claim(self, transport: MediaTransport, session_id: uuid.UUID) -> Any | None:
        """Bind the stream to its admitted session, once. ``None`` when the session does not
        exist, belongs to another carrier call, has ended, or already has a stream."""
        call = transport.call
        async with self._db.acquire() as conn:
            row = await conn.fetchrow(
                """
                UPDATE call_sessions SET stream_id = $4
                WHERE id = $1 AND carrier = $2 AND carrier_call_id = $3
                  AND stream_id IS NULL AND ended_at IS NULL
                RETURNING portfolio_id, from_address, to_address
                """,
                session_id,
                call.carrier,
                call.call_id,
                call.stream_id,
            )
        if row is None:
            log.warning(
                "media stream refused: no open, unclaimed call session for it",
                extra={"call_session_id": str(session_id)},
            )
        return row

    async def _run(self, transport: MediaTransport, session_id: uuid.UUID, row: Any) -> None:
        call = transport.call
        portfolio_id: uuid.UUID = row["portfolio_id"]
        # Twilio's Media Streams ``start`` message carries no caller number; the voice webhook
        # did, and admission recorded it on the session row. A number the carrier sent on the
        # stream wins.
        caller = normalize_phone(call.from_number or row["from_address"] or "")
        our_number = normalize_phone(call.to_number or "") or row["to_address"]
        policy = await self._policies.get_active(portfolio_id)
        identity = await self._identity.resolve(
            portfolio_id=portfolio_id, kind=ContactKind.PHONE, address=caller or ""
        )
        party = identity.party
        now = self._clock.now()
        record, created = await self._store.open_or_continue(
            portfolio_id=portfolio_id,
            party_id=party.id if party is not None else None,
            origin_address=caller or f"{call.carrier}:{call.call_id}",
            channel=Channel.VOICE,
            continuity_window=policy.policy.conversation.continuity_window,
            reason="inbound_call",
        )
        await self._record_start(
            transport, session_id, record, identity, now, created, caller, our_number
        )

        can_text = caller is not None and policy.policy.conversation.follow_up_on_dropped_call
        w = self._wording
        org = _org(policy.policy)
        fallback = (w.fallback_with_text if can_text else w.fallback_without_text).format(org=org)
        closing = (w.closing_with_text if can_text else w.closing_without_text).format(org=org)
        state = CallState(
            call_session_id=session_id,
            conversation_id=record.id,
            portfolio_id=portfolio_id,
            policy=policy,
            identity=identity,
            caller=caller,
            our_number=our_number,
            fallback_utterance=fallback,
        )
        observer = CallObserver(self._store, self._escalator, state)
        report: SessionReport | None = None
        try:
            context = await self._assembler.assemble(
                record.id, channel=Channel.VOICE, max_history_tokens=self._max_tokens,
                for_reply=False,
            )  # fmt: skip
            session_context = VoiceSessionContext(
                conversation_id=str(record.id),
                portfolio_id=str(portfolio_id),
                party_id=str(party.id) if party is not None else None,
                system_prompt=self._prompts.build(policy=policy.policy, context=context),
                history=context.history,
                greeting=policy.policy.conversation.greeting,
                fallback_utterance=fallback,
                closing_utterance=closing,
                guidance={
                    key: SpokenGuidance(key, g.voice)
                    for key, g in policy.policy.safety.guidance.items()
                },
            )
            deps = VoiceSessionDependencies(
                transport=transport,
                recognizer=self._providers.recognizer(),
                synthesizer=self._providers.synthesizer(),
                model=self._providers.model,
                tools=self._providers.tools(
                    CallScope(
                        portfolio_id,
                        record.id,
                        session_id,
                        party.id if party is not None else None,
                        policy,
                    )
                ),
                observer=observer,
                safety=self._safety_evaluator(policy.policy, identity),
                clock=LoopClock(self._clock.now()),
            )
            report = await self._runner.run(deps, session_context, self._config)
        except Exception:
            log.exception("voice session failed", extra={"call_session_id": str(session_id)})
            state.provider_failure = True
            try:
                await transport.hangup()
            except Exception:
                log.exception("hangup after session failure failed")
        await self._finish(state, report, can_text=can_text)

    def _safety_evaluator(
        self, policy: Policy, identity: IdentityResolution
    ) -> Callable[[str], SafetyAssessment]:
        occupancy = identity.occupancy
        tz = policy.timezone_for(occupancy.property_ref if occupancy else None)

        def evaluate(text: str) -> SafetyAssessment:
            local_date = self._clock.now().astimezone(tz).date()
            return evaluate_safety(text, policy.safety, local_date=local_date)

        return evaluate

    async def _record_start(
        self,
        transport: MediaTransport,
        session_id: uuid.UUID,
        record: ConversationRecord,
        identity: IdentityResolution,
        now: datetime,
        created: bool,
        caller: str | None,
        our_number: str | None,
    ) -> None:
        call = transport.call
        events = [
            NewEvent(
                event_id=derive_event_id(session_id, "call.started"),
                channel=Channel.VOICE,
                actor=_HOST,
                occurred_at=now,
                payload=CallStarted(
                    call_session_id=session_id,
                    carrier=call.carrier,
                    carrier_call_id=call.call_id,
                    from_number=call.from_number or caller,
                    to_number=call.to_number or our_number,
                ),
            )
        ]
        if created or identity.status is not ResolutionStatus.UNKNOWN:
            occ = identity.occupancy
            events.append(
                NewEvent(
                    event_id=derive_event_id(session_id, "identity.resolved"),
                    channel=Channel.VOICE,
                    actor=_HOST,
                    occurred_at=now,
                    payload=IdentityResolved(
                        status=identity.status.value,
                        party_id=identity.party.id if identity.party else None,
                        method=identity.method,
                        unit_ref=occ.unit_ref if occ else None,
                        property_ref=occ.property_ref if occ else None,
                    ),
                )
            )
        async with self._db.transaction() as conn:
            await conn.execute(
                "UPDATE call_sessions SET conversation_id = $2 WHERE id = $1",
                session_id,
                record.id,
            )
            await self._store.append_in(conn, record.id, events)

    async def _finish(
        self, state: CallState, report: SessionReport | None, *, can_text: bool
    ) -> None:
        now = self._clock.now()
        if report is not None and report.provider_failure:
            state.provider_failure = True
        stop = report.stop_reason if report is not None else None
        if stop is None and state.disconnect is not None:
            stop = state.disconnect.reason
        reason = stop.value if stop is not None else "session_error"
        if state.provider_failure and stop is not StopReason.TRANSPORT_LOST:
            reason = f"{reason}:provider_failure"
        dropped = stop is StopReason.TRANSPORT_LOST or state.provider_failure
        # The engine closes a call that reaches ``max_call_s`` with the closing line, which
        # promises a text when the caller can receive one.
        ended_by = report.ended_by if report is not None else None
        if ended_by is None and state.disconnect is not None:
            ended_by = state.disconnect.ended_by
        timed_out = not dropped and ended_by == "max_duration"
        if timed_out:
            reason = f"{reason}:max_duration"
        metrics: dict[str, Any] = {
            "turns": report.turns if report else 0,
            "interruptions": report.interruptions if report else 0,
            "duration_s": report.duration_s if report else 0.0,
            "speculative_hits": state.speculative_hits,
            "persist_failures": state.persist_failures,
        }
        for name, values in state.latencies.items():
            ordered = sorted(values)
            metrics[name] = {
                "count": len(ordered),
                "p50": ordered[len(ordered) // 2],
                "max": ordered[-1],
            }
        async with self._db.transaction() as conn:
            await conn.execute(
                """
                UPDATE call_sessions SET ended_at = COALESCE(ended_at, $2), end_reason = $3,
                       metrics = $4
                WHERE id = $1
                """,
                state.call_session_id,
                now,
                reason,
                metrics,
            )
            await self._store.append_in(
                conn,
                state.conversation_id,
                [
                    NewEvent(
                        event_id=derive_event_id(state.call_session_id, "call.ended"),
                        channel=Channel.VOICE,
                        actor=_HOST,
                        occurred_at=now,
                        payload=CallEnded(
                            call_session_id=state.call_session_id,
                            reason=reason,
                            duration_ms=int((report.duration_s if report else 0.0) * 1000),
                            turns=report.turns if report else 0,
                        ),
                    )
                ],
            )
            if (dropped or timed_out) and can_text and state.caller is not None:
                await _queue_follow_up(
                    conn,
                    self._store,
                    portfolio_id=state.portfolio_id,
                    conversation_id=state.conversation_id,
                    call_session_id=state.call_session_id,
                    caller=state.caller,
                    our_number=state.our_number,
                    policy=state.policy.policy,
                    template=(
                        self._wording.time_limit_sms if timed_out else self._wording.follow_up_sms
                    ),
                    purpose="time_limit_follow_up" if timed_out else "dropped_call_follow_up",
                    at=now,
                )
            await notify_change(
                conn, Change(ChangeKind.CALL, state.portfolio_id, str(state.call_session_id))
            )


async def reap_stale_calls(
    db: Database,
    now: datetime,
    max_age: timedelta,
    *,
    policies: ActivePolicyCache,
    wording: SessionWording | None = None,
    limit: int = 100,
) -> list[uuid.UUID]:
    """Close call sessions left open by a host that died (no ``ended_at`` after
    ``max_age``, which must exceed the maximum call duration). Connected calls with a
    conversation and a textable caller get the dropped-call follow-up (same idempotency key as
    the live path, so a host that did finish cannot cause a second SMS)."""
    store = PgConversationStore(db)
    wording = wording or SessionWording()
    reaped: list[uuid.UUID] = []
    async with db.transaction() as conn:
        rows = await conn.fetch(
            """
            SELECT id, portfolio_id, conversation_id, from_address, to_address, connected_at
            FROM call_sessions
            WHERE ended_at IS NULL AND started_at < $1
            ORDER BY started_at LIMIT $2
            FOR UPDATE SKIP LOCKED
            """,
            now - max_age,
            limit,
        )
        for row in rows:
            sid: uuid.UUID = row["id"]
            connected = row["conversation_id"] is not None
            await conn.execute(
                "UPDATE call_sessions SET ended_at = $2, end_reason = $3 WHERE id = $1",
                sid,
                now,
                "reaped" if connected else "never_connected",
            )
            reaped.append(sid)
            if not connected:
                continue
            conversation_id: uuid.UUID = row["conversation_id"]
            await store.append_in(
                conn,
                conversation_id,
                [
                    NewEvent(
                        event_id=derive_event_id(sid, "call.ended"),
                        channel=Channel.VOICE,
                        actor=Actor.system("voice-reaper"),
                        occurred_at=now,
                        payload=CallEnded(
                            call_session_id=sid, reason="reaped", duration_ms=0, turns=0
                        ),
                    )
                ],
            )
            caller = normalize_phone(row["from_address"] or "")
            try:
                policy = await policies.get_active(row["portfolio_id"])
            except NotFound:
                log.warning(
                    "no active policy; dropped-call follow-up skipped", extra={"id": str(sid)}
                )
                continue
            if caller is not None and policy.policy.conversation.follow_up_on_dropped_call:
                await _queue_follow_up(
                    conn,
                    store,
                    portfolio_id=row["portfolio_id"],
                    conversation_id=conversation_id,
                    call_session_id=sid,
                    caller=caller,
                    our_number=row["to_address"],
                    policy=policy.policy,
                    template=wording.follow_up_sms,
                    purpose="dropped_call_follow_up",
                    at=now,
                )
    return reaped


__all__ = [
    "CALL_SESSION_PARAMETER",
    "CallObserver",
    "CallScope",
    "CallState",
    "SessionWording",
    "VoiceCallHost",
    "VoiceProviders",
    "reap_stale_calls",
]
