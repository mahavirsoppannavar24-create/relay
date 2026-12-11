"""Inbound text routing (SMS / e-mail) and the leased inbox processor.

``PgInboundRouter.route`` handles one ``inbound_messages`` row:

1. portfolio from ``channel_endpoints`` (the number/address the party wrote to);
2. identity of the sender, then the conversation (``open_or_continue``), whose id is pinned
   on the inbox row in the same transaction that appends ``message.received`` (event id
   derived from the inbox id);
3. deterministic safety evaluation: an emergency goes to the ``SafetyEscalator`` and the
   reply is the policy guidance -- no model call on that path;
4. prompt answers (``prompts.py``): the prompt is resolved, the matching workflow signal is
   sent with an id derived from the inbox id, and ``prompt.resolved`` is recorded;
   unusable answers get a deterministic clarification;
5. otherwise ``TextResponder.respond`` with context bounded at the received event. If the
   responder is unavailable the sender gets a holding reply and staff are notified
   (``relay.conversations.staff``).

Every step is keyed by the inbox row id, so re-delivery after a crash at any point converges:
the event append is idempotent by event id, the prompt resolution replays its stored signal,
the workflow deduplicates signal ids, outbox keys are derived, and the responder is idempotent
on the trigger event id.

``InboxProcessor`` claims rows with ``FOR UPDATE SKIP LOCKED`` and a lease (owner + expiry),
processes them, and records success, a retry with exponential backoff, or ``dead`` after
``max_attempts``. A crashed worker's rows become claimable again when the lease expires.

* Ordering. Messages from one sender are processed in arrival order: a row is not claimable
  while an earlier row from the same sender is still pending or leased (head-of-line
  blocking per sender keeps "1" then "actually 2" in order). Emergencies are exempt: before
  each claim, ready rows are pre-screened with the deterministic safety rules and matches
  are claimed first, whatever is ahead of them. A tenant whose earlier reply is stuck in
  retry (workflow signal timing out) still gets an immediate page for "sparks from the
  outlet". The exempt message may be logged ahead of the earlier one in the thread.
* Concurrency and leases. A claimed batch holds at most one row per sender (the ordering
  rule), so its rows are routed concurrently; every row's processing therefore starts when
  its lease does and is bounded by ``0.8 * lease``. Completion is fenced on
  ``(lease_owner, attempts)``: a worker whose lease expired and was re-claimed -- by
  another worker or by itself -- cannot overwrite the newer attempt's outcome.
* Owed safety reports (emergencies escalated while the workflow service was down) are
  retried every ``safety_retry_interval`` from the conversation log.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from relay.conversations.context import PgContextAssembler
from relay.conversations.escalation import Detection, SafetyEscalator
from relay.conversations.events import (
    HandoffRequested,
    IdentityResolved,
    MessageQueued,
    MessageReceived,
    NewEvent,
    PromptResolved,
    StoredEvent,
)
from relay.conversations.identity import normalize_address
from relay.conversations.policy_cache import ActivePolicyCache
from relay.conversations.prompts import Clarification, PromptAnswer, PromptResolver
from relay.conversations.protocols import (
    ConversationRecord,
    IdentityResolution,
    IdentityResolver,
    ResolutionStatus,
    RouteOutcome,
    TextResponder,
)
from relay.conversations.staff import STAFF_NOTICE_COOLDOWN, describe_sender, notify_staff
from relay.conversations.store import PgConversationStore, derive_event_id
from relay.domain.clock import Clock, SystemClock
from relay.domain.enums import ActorKind, Channel, ContactKind, OutboxChannel
from relay.domain.errors import (
    CapabilityUnavailable,
    ConfigurationError,
    InvalidInput,
    NotFound,
    ProviderError,
    RelayError,
)
from relay.domain.ids import derive_key
from relay.domain.refs import Actor
from relay.integrations.delivery.protocol import EmailPayload, NewOutboxMessage, SmsPayload
from relay.observability import names
from relay.observability.instruments import counter, latency_histogram, tracer
from relay.policy.safety import evaluate_safety
from relay.policy.store import PolicyVersion
from relay.storage.db import Connection, Database
from relay.storage.outbox import enqueue
from relay.workflows.contracts import (
    CompletionReport,
    ContractorResponse,
    SlotSelection,
    VerificationResponse,
    WorkflowGateway,
)

log = logging.getLogger(__name__)

_ROUTER = Actor.system("inbox-router")


@dataclass(frozen=True, slots=True)
class _Inbound:
    id: uuid.UUID
    portfolio_id: uuid.UUID
    provider: str
    provider_message_id: str
    channel: Channel
    from_address: str
    to_address: str
    subject: str | None
    body: str
    received_at: Any
    conversation_id: uuid.UUID | None
    sender_verified: bool = True
    sender_auth: str | None = None


_UNVERIFIED_SENDER = IdentityResolution(
    status=ResolutionStatus.UNKNOWN,
    party=None,
    candidates=(),
    occupancy=None,
    method="sender_unverified",
)


class PgInboundRouter:
    def __init__(
        self,
        db: Database,
        store: PgConversationStore,
        identity: IdentityResolver,
        assembler: PgContextAssembler,
        responder: TextResponder,
        gateway: WorkflowGateway,
        escalator: SafetyEscalator,
        policies: ActivePolicyCache,
        *,
        prompts: PromptResolver | None = None,
        clock: Clock | None = None,
        max_history_tokens: int = 6000,
        signal_timeout: timedelta = timedelta(seconds=10),
        default_country_code: str | None = None,
        staff_notice_cooldown: timedelta = STAFF_NOTICE_COOLDOWN,
    ) -> None:
        self._db = db
        self._staff_cooldown = staff_notice_cooldown
        self._store = store
        self._identity = identity
        self._assembler = assembler
        self._responder = responder
        self._gateway = gateway
        self._escalator = escalator
        self._policies = policies
        self._prompts = prompts or PromptResolver()
        self._clock = clock or SystemClock()
        self._max_tokens = max_history_tokens
        self._signal_timeout = signal_timeout.total_seconds()
        self._country = default_country_code

    async def route(self, inbound_message_id: uuid.UUID) -> RouteOutcome:
        with tracer().start_as_current_span(names.SPAN_INBOX_ROUTE) as span:
            outcome = await self._route(inbound_message_id)
            span.set_attribute(names.ATTR_OUTCOME, outcome.value)
            counter(names.M_INBOX_ROUTED).add(1, {names.ATTR_OUTCOME: outcome.value})
            return outcome

    async def _route(self, inbound_id: uuid.UUID) -> RouteOutcome:
        msg = await self._load(inbound_id)
        kind = ContactKind.PHONE if msg.channel is Channel.SMS else ContactKind.EMAIL
        to_norm = normalize_address(kind, msg.to_address, default_country_code=self._country)
        from_norm = normalize_address(kind, msg.from_address, default_country_code=self._country)
        async with self._db.acquire() as conn:
            endpoint = await conn.fetchval(
                "SELECT portfolio_id FROM channel_endpoints WHERE channel = $1 AND address = $2",
                msg.channel.value,
                to_norm or msg.to_address,
            )
        if endpoint is None or endpoint != msg.portfolio_id:
            log.warning(
                "inbound message for an address not configured for its portfolio",
                extra={"inbound_id": str(inbound_id), "channel": msg.channel.value},
            )
            return RouteOutcome.UNROUTABLE
        try:
            policy = await self._policies.get_active(msg.portfolio_id)
        except NotFound as exc:
            raise ConfigurationError("policy", [str(exc)]) from exc

        if msg.sender_verified:
            identity = await self._identity.resolve(
                portfolio_id=msg.portfolio_id, kind=kind, address=from_norm or msg.from_address
            )
        else:
            # Anyone can put a resident's address in From. Without an aligned SPF/DKIM pass
            # the message is handled as from an unknown sender: it is still answered (at
            # that address) and an emergency in it still pages on-call, but it cannot act
            # on the resident's requests or prompts, or see them.
            log.warning(
                "inbound e-mail sender not authenticated; not identified from its address",
                extra={"inbound_id": str(inbound_id), "verdict": msg.sender_auth or "unknown"},
            )
            identity = _UNVERIFIED_SENDER
        party = identity.party
        record, received = await self._record_receipt(msg, identity, policy, from_norm)
        text = f"{msg.subject}\n{msg.body}" if msg.subject else msg.body

        occupancy = identity.occupancy
        tz = policy.policy.timezone_for(occupancy.property_ref if occupancy else None)
        assessment = evaluate_safety(
            text, policy.policy.safety, local_date=msg.received_at.astimezone(tz).date()
        )
        if assessment.is_emergency:
            result = await self._escalator.escalate(
                Detection(
                    portfolio_id=msg.portfolio_id,
                    conversation_id=record.id,
                    policy=policy.policy,
                    policy_version=policy.version,
                    assessment=assessment,
                    channel=msg.channel,
                    description=text,
                    source_key=str(inbound_id),
                    occurred_at=msg.received_at,
                    party=party,
                    occupancy=occupancy,
                    reporter_address=from_norm,
                    reply_from=to_norm,
                    trigger_event_id=received.event_id,
                )
            )
            if result.workflow_error is not None:
                # On-call has been paged and the reporter has the guidance. The owed report
                # is recorded in the conversation log and retried by
                # ``retry_pending_safety_reports``; holding this row back would also hold
                # back every later message from the sender.
                log.warning(
                    "emergency escalated without a maintenance request; report owed",
                    extra={"inbound_id": str(inbound_id)},
                )
            return RouteOutcome.EMERGENCY_ESCALATED

        if party is not None:
            async with self._db.transaction() as conn:
                answer = await self._prompts.resolve(
                    conn,
                    party=party,
                    inbound_id=inbound_id,
                    text=msg.body,
                    received_at=msg.received_at,
                )
                if isinstance(answer, Clarification):
                    await self._reply(
                        conn,
                        msg,
                        record,
                        from_norm,
                        to_norm,
                        answer.text,
                        purpose="prompt_clarification",
                    )
            if isinstance(answer, PromptAnswer):
                await self._signal(answer)
                await self._store.append(
                    record.id,
                    [
                        NewEvent(
                            event_id=derive_event_id(inbound_id, "prompt.resolved"),
                            channel=msg.channel,
                            actor=_ROUTER,
                            occurred_at=msg.received_at,
                            payload=PromptResolved(
                                prompt_id=answer.prompt_id,
                                resolution=answer.resolution(inbound_id),
                            ),
                            causation_id=received.event_id,
                        )
                    ],
                )
                return RouteOutcome.WORKFLOW_SIGNALLED
            if isinstance(answer, Clarification):
                return RouteOutcome.CLARIFICATION_SENT

        context = await self._assembler.assemble(
            record.id,
            channel=msg.channel,
            max_history_tokens=self._max_tokens,
            through_seq=received.seq,
            for_reply=True,
        )
        try:
            await self._responder.respond(context=context, trigger=received)
        except (CapabilityUnavailable, ProviderError) as exc:
            if isinstance(exc, ProviderError) and exc.retryable:
                raise
            await self._holding_reply(msg, record, identity, from_norm, to_norm, policy, exc)
        return RouteOutcome.DIALOGUE_REPLY

    async def is_emergency(self, portfolio_id: uuid.UUID, text: str, received_at: datetime) -> bool:
        """Deterministic pre-screen used to take emergencies out of per-sender ordering.

        Uses the portfolio's default time zone (the property is not known before identity
        resolution); ``route`` re-evaluates with the property's zone. The zone only matters
        for seasonal rules on the day a month changes, and a miss here only means the
        message is routed in its normal turn."""
        try:
            policy = await self._policies.get_active(portfolio_id)
        except NotFound:
            return False
        local_date = received_at.astimezone(policy.policy.timezone_for(None)).date()
        return evaluate_safety(text, policy.policy.safety, local_date=local_date).is_emergency

    async def retry_pending_safety_reports(self, *, limit: int = 20) -> int:
        """Create the maintenance requests owed by emergencies escalated while the workflow
        service was unreachable (text and voice alike); see ``SafetyEscalator``."""
        return await self._escalator.retry_pending_reports(
            self._policies, now=self._clock.now(), limit=limit
        )

    async def _load(self, inbound_id: uuid.UUID) -> _Inbound:
        async with self._db.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT id, portfolio_id, provider, provider_message_id, channel, from_address,
                       to_address, subject, body, received_at, conversation_id,
                       sender_verified, sender_auth
                FROM inbound_messages WHERE id = $1
                """,
                inbound_id,
            )
        if row is None:
            raise NotFound(f"inbound message {inbound_id} does not exist")
        return _Inbound(
            id=row["id"],
            portfolio_id=row["portfolio_id"],
            provider=row["provider"],
            provider_message_id=row["provider_message_id"],
            channel=Channel(row["channel"]),
            from_address=row["from_address"],
            to_address=row["to_address"],
            subject=row["subject"],
            body=row["body"],
            received_at=row["received_at"],
            conversation_id=row["conversation_id"],
            sender_verified=row["sender_verified"],
            sender_auth=row["sender_auth"],
        )

    async def _record_receipt(
        self,
        msg: _Inbound,
        identity: IdentityResolution,
        policy: PolicyVersion,
        from_norm: str | None,
    ) -> tuple[ConversationRecord, StoredEvent]:
        party = identity.party
        created = False
        if msg.conversation_id is not None:
            record = await self._store.get(msg.conversation_id)
        else:
            record, created = await self._store.open_or_continue(
                portfolio_id=msg.portfolio_id,
                party_id=party.id if party is not None else None,
                origin_address=from_norm or msg.from_address.strip().lower(),
                channel=msg.channel,
                continuity_window=policy.policy.conversation.continuity_window,
                reason=f"inbound_{msg.channel.value}",
            )
        events: list[NewEvent] = []
        if created:
            events.append(
                NewEvent(
                    event_id=derive_event_id(msg.id, "identity.resolved"),
                    channel=msg.channel,
                    actor=_ROUTER,
                    occurred_at=msg.received_at,
                    payload=IdentityResolved(
                        status=identity.status.value,
                        party_id=party.id if party else None,
                        method=identity.method,
                        unit_ref=identity.occupancy.unit_ref if identity.occupancy else None,
                        property_ref=(
                            identity.occupancy.property_ref if identity.occupancy else None
                        ),
                    ),
                )
            )
        sender_kind = ActorKind.TENANT
        if party is not None and party.kind.value == "vendor":
            sender_kind = ActorKind.VENDOR
        events.append(
            NewEvent(
                event_id=derive_event_id(msg.id, "message.received"),
                channel=msg.channel,
                actor=Actor(
                    sender_kind,
                    str(party.id) if party else (from_norm or msg.from_address),
                    party.display_name if party else "",
                ),
                occurred_at=msg.received_at,
                payload=MessageReceived(
                    inbound_message_id=msg.id,
                    provider=msg.provider,
                    provider_message_id=msg.provider_message_id,
                    from_address=from_norm or msg.from_address,
                    subject=msg.subject,
                    body=msg.body,
                    sender_verified=msg.sender_verified,
                    sender_auth=None if msg.sender_verified else msg.sender_auth,
                ),
            )
        )
        async with self._db.transaction() as conn:
            stored = await self._store.append_in(conn, record.id, events)
            await conn.execute(
                "UPDATE inbound_messages SET conversation_id = $2 "
                "WHERE id = $1 AND conversation_id IS NULL",
                msg.id,
                record.id,
            )
        return record, stored[-1]

    async def _signal(self, answer: PromptAnswer) -> None:
        request_id = str(answer.request_id)
        signal = answer.signal
        async with asyncio.timeout(self._signal_timeout):
            if isinstance(signal, SlotSelection):
                await self._gateway.slot_selected(request_id, signal)
            elif isinstance(signal, ContractorResponse):
                await self._gateway.contractor_response(request_id, signal)
            elif isinstance(signal, CompletionReport):
                await self._gateway.completion_reported(request_id, signal)
            elif isinstance(signal, VerificationResponse):
                await self._gateway.verification_response(request_id, signal)

    async def _reply(
        self,
        conn: Connection,
        msg: _Inbound,
        record: ConversationRecord,
        to: str | None,
        sender: str | None,
        body: str,
        *,
        purpose: str,
    ) -> None:
        if to is None:
            log.warning("cannot reply: sender address did not normalise", extra={"id": str(msg.id)})
            return
        key = derive_key("outbox.inbox_reply", msg.id, purpose)
        message: NewOutboxMessage
        if msg.channel is Channel.SMS:
            message = NewOutboxMessage(
                portfolio_id=msg.portfolio_id,
                idempotency_key=key,
                channel=OutboxChannel.SMS,
                recipient=to,
                payload=SmsPayload(to=to, body=body, from_number=sender),
                conversation_id=record.id,
            )
        else:
            subject = f"Re: {msg.subject}" if msg.subject else "Re: your message"
            message = NewOutboxMessage(
                portfolio_id=msg.portfolio_id,
                idempotency_key=key,
                channel=OutboxChannel.EMAIL,
                recipient=to,
                payload=EmailPayload(to=to, subject=subject[:998], text=body),
                conversation_id=record.id,
            )
        result = await enqueue(conn, message)
        await self._store.append_in(
            conn,
            record.id,
            [
                NewEvent(
                    event_id=derive_event_id(msg.id, "reply", purpose),
                    channel=msg.channel,
                    actor=_ROUTER,
                    occurred_at=self._clock.now(),
                    payload=MessageQueued(
                        outbox_id=result.id,
                        channel=msg.channel,
                        recipient=to,
                        body=body,
                        purpose=purpose,
                    ),
                )
            ],
        )

    async def _holding_reply(
        self,
        msg: _Inbound,
        record: ConversationRecord,
        identity: IdentityResolution,
        to: str | None,
        sender: str | None,
        policy: PolicyVersion,
        exc: RelayError,
    ) -> None:
        """Answer without the text responder and hand the conversation to staff: the reply,
        the ``handoff.requested`` event and the staff notice commit together, so the promise
        made to the resident always has someone told to keep it."""
        log.error(
            "text responder unavailable; sending holding reply and requesting handoff",
            extra={"inbound_id": str(msg.id), "error": exc.code},
        )
        org = policy.policy.conversation.organization_name
        body = f"Thanks, we have your message. Someone from {org} will get back to you shortly."
        reason = f"text responder: {exc.code}"
        occ = identity.occupancy
        who = describe_sender(
            identity.party.display_name if identity.party is not None else None,
            occ.unit_label if occ is not None else None,
            occ.property_label if occ is not None else None,
        )
        summary = (
            f"A resident message needs a reply from staff: the automated assistant is "
            f"unavailable ({exc.code}). From {who} at {to or msg.from_address} via "
            f"{msg.channel.value}. Conversation {record.id}."
        )
        async with self._db.transaction() as conn:
            await self._reply(conn, msg, record, to, sender, body, purpose="holding_reply")
            await notify_staff(
                conn,
                policy=policy.policy,
                portfolio_id=msg.portfolio_id,
                conversation_id=record.id,
                summary=summary,
                subject=f"{org}: resident message needs a reply",
                cooldown=self._staff_cooldown,
            )
            await self._store.append_in(
                conn,
                record.id,
                [
                    NewEvent(
                        event_id=derive_event_id(msg.id, "handoff"),
                        channel=Channel.SYSTEM,
                        actor=_ROUTER,
                        occurred_at=self._clock.now(),
                        payload=HandoffRequested(reason=reason),
                    )
                ],
            )


# --- inbox processor ------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class InboxSettings:
    lease: timedelta = timedelta(seconds=60)
    batch_size: int = 5
    """Rows claimed per batch; they are routed concurrently, so this also bounds the number
    of messages in flight per worker and the database connections they hold (kept well
    under the default pool of 10, which the worker's other loops share)."""
    max_attempts: int = 8
    backoff_base: timedelta = timedelta(seconds=2)
    backoff_max: timedelta = timedelta(minutes=10)
    poll_interval: timedelta = timedelta(seconds=1)
    emergency_screen_limit: int = 100
    """Most recent ready rows pre-screened for emergencies per batch."""
    safety_retry_interval: timedelta = timedelta(seconds=30)


_PERMANENT = (InvalidInput, NotFound)

_CLAIMABLE = """
    ((c.status = 'pending' AND c.next_attempt_at <= now())
     OR (c.status = 'processing' AND c.lease_expires_at < now()))
"""


@dataclass(frozen=True, slots=True)
class Claim:
    id: uuid.UUID
    attempt: int
    """``attempts`` after this claim: with the owner, the fencing token of the lease."""
    lag_ms: float = 0.0
    """Milliseconds from receipt to this claim, measured on the database clock (the one
    that stamped ``received_at``) so that host clock skew does not distort it."""


def _lag_at_end(claim: Claim, began: float) -> float:
    return claim.lag_ms + (time.monotonic() - began) * 1000


class InboxProcessor:
    def __init__(
        self,
        db: Database,
        router: PgInboundRouter,
        *,
        owner: str,
        settings: InboxSettings | None = None,
    ) -> None:
        self._db = db
        self._router = router
        self._owner = owner
        self._settings = settings or InboxSettings()

    async def claim_emergencies(self) -> list[Claim]:
        """Claim ready rows that the deterministic safety rules mark as emergencies,
        ignoring per-sender ordering."""
        s = self._settings
        async with self._db.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT c.id, c.portfolio_id, c.subject, c.body, c.received_at
                FROM inbound_messages c
                WHERE {_CLAIMABLE}
                ORDER BY c.received_at DESC
                LIMIT $1
                """,  # noqa: S608 - constant predicate
                s.emergency_screen_limit,
            )
        urgent: list[uuid.UUID] = []
        for row in rows:
            text = f"{row['subject']}\n{row['body']}" if row["subject"] else row["body"]
            try:
                emergency = await self._router.is_emergency(
                    row["portfolio_id"], text, row["received_at"]
                )
            except Exception:
                # The screen is an accelerator; the row is still routed in its normal turn.
                log.exception("emergency pre-screen failed", extra={"inbound_id": str(row["id"])})
                continue
            if emergency:
                urgent.append(row["id"])
        if not urgent:
            return []
        async with self._db.transaction() as conn:
            claimed = await conn.fetch(
                f"""
                UPDATE inbound_messages m
                SET status = 'processing', lease_owner = $1,
                    lease_expires_at = now() + $2::interval, attempts = m.attempts + 1
                WHERE m.id IN (
                    SELECT c.id FROM inbound_messages c
                    WHERE c.id = ANY($3::uuid[]) AND {_CLAIMABLE}
                    FOR UPDATE SKIP LOCKED)
                RETURNING m.id, m.attempts,
                          extract(epoch FROM clock_timestamp() - m.received_at) * 1000
                          AS lag_ms
                """,  # noqa: S608 - constant predicate
                self._owner,
                s.lease,
                urgent,
            )
        return [Claim(r["id"], r["attempts"], float(r["lag_ms"])) for r in claimed]

    async def claim(self) -> list[Claim]:
        s = self._settings
        async with self._db.transaction() as conn:
            rows = await conn.fetch(
                f"""
                UPDATE inbound_messages m
                SET status = 'processing', lease_owner = $1,
                    lease_expires_at = now() + $2::interval, attempts = m.attempts + 1
                WHERE m.id IN (
                    SELECT c.id FROM inbound_messages c
                    WHERE {_CLAIMABLE}
                      AND NOT EXISTS (
                          SELECT 1 FROM inbound_messages e
                          WHERE e.portfolio_id = c.portfolio_id
                            AND e.from_address = c.from_address
                            AND e.status IN ('pending', 'processing')
                            AND (e.received_at, e.id) < (c.received_at, c.id))
                    ORDER BY c.next_attempt_at
                    LIMIT $3
                    FOR UPDATE SKIP LOCKED)
                RETURNING m.id, m.attempts,
                          extract(epoch FROM clock_timestamp() - m.received_at) * 1000
                          AS lag_ms
                """,  # noqa: S608 - constant predicate
                self._owner,
                s.lease,
                s.batch_size,
            )
        return [Claim(r["id"], r["attempts"], float(r["lag_ms"])) for r in rows]

    async def run_once(self) -> int:
        """Claim and process one batch (emergencies first); returns how many rows were
        claimed."""
        claims = await self.claim_emergencies()
        try:
            claims += await self.claim()
        except Exception:
            if not claims:
                raise
            # Route the emergencies already leased; the regular claim is retried next turn.
            log.exception("inbox claim failed")
        if claims:
            async with asyncio.TaskGroup() as tg:
                for c in claims:
                    tg.create_task(self._process_guarded(c), name=f"inbox-{c.id}")
        return len(claims)

    async def retry_safety_reports(self) -> int:
        return await self._router.retry_pending_safety_reports()

    async def run(self, stop: asyncio.Event) -> None:
        loop = asyncio.get_running_loop()
        retry_every = self._settings.safety_retry_interval.total_seconds()
        next_retry = loop.time()
        while not stop.is_set():
            try:
                claimed = await self.run_once()
            except Exception:
                log.exception("inbox claim failed")
                claimed = 0
            if loop.time() >= next_retry:
                next_retry = loop.time() + retry_every
                try:
                    await self.retry_safety_reports()
                except Exception:
                    log.exception("retrying owed safety reports failed")
            if claimed == 0:
                try:
                    async with asyncio.timeout(self._settings.poll_interval.total_seconds()):
                        await stop.wait()
                except TimeoutError:
                    pass

    async def _process_guarded(self, claim: Claim) -> None:
        # One row's bookkeeping failure (database gone) must not cancel its batch siblings;
        # an unrecorded outcome is recovered when the lease expires.
        try:
            await self._process(claim)
        except Exception:
            log.exception("recording inbox outcome failed", extra={"inbound_id": str(claim.id)})

    async def _process(self, claim: Claim) -> None:
        # Bound the work by the lease so that the row is not processed concurrently by a
        # second worker after it was reclaimed (routing is idempotent either way).
        budget = self._settings.lease.total_seconds() * 0.8
        lag = latency_histogram(names.M_INBOX_LAG)
        lag.record(claim.lag_ms, {names.ATTR_OUTCOME: "claimed"})
        began = time.monotonic()
        try:
            async with asyncio.timeout(budget):
                outcome = await self._router.route(claim.id)
        except Exception as exc:
            lag.record(_lag_at_end(claim, began), {names.ATTR_OUTCOME: "failed"})
            await self._failed(claim, exc)
            return
        lag.record(_lag_at_end(claim, began), {names.ATTR_OUTCOME: outcome.value})
        async with self._db.acquire() as conn:
            await conn.execute(
                """
                UPDATE inbound_messages
                SET status = 'done', processed_at = now(), lease_owner = NULL,
                    lease_expires_at = NULL,
                    last_error = CASE WHEN $4 = 'unroutable' THEN 'unroutable' ELSE NULL END
                WHERE id = $1 AND lease_owner = $2 AND attempts = $3
                """,
                claim.id,
                self._owner,
                claim.attempt,
                outcome.value,
            )

    async def _failed(self, claim: Claim, exc: Exception) -> None:
        s = self._settings
        log.warning(
            "inbound routing failed",
            extra={"inbound_id": str(claim.id), "error": type(exc).__name__},
        )
        permanent = isinstance(exc, _PERMANENT)
        error = f"{type(exc).__name__}: {exc}"[:2000]
        async with self._db.acquire() as conn:
            await conn.execute(
                """
                UPDATE inbound_messages
                SET status = CASE WHEN $4 OR attempts >= $5 THEN 'dead' ELSE 'pending' END,
                    next_attempt_at = now() + LEAST($6::interval * power(2, attempts - 1),
                                                    $7::interval),
                    lease_owner = NULL, lease_expires_at = NULL, last_error = $8
                WHERE id = $1 AND lease_owner = $2 AND attempts = $3
                """,
                claim.id,
                self._owner,
                claim.attempt,
                permanent,
                s.max_attempts,
                s.backoff_base,
                s.backoff_max,
                error,
            )


__all__ = ["Claim", "InboxProcessor", "InboxSettings", "PgInboundRouter"]
