"""Deterministic safety escalation shared by the voice and text paths.

Triggered by a policy safety rule, never by the dialogue model, and never waits on it.

Incidents
---------
Dedupe is scoped to an *incident*, never to the conversation thread. A thread lives for a
sliding continuity window (days) and routinely outlasts a whole request lifecycle; a tenant
who reports a gas smell again after the first request was closed is reporting a new
emergency, and on-call must be paged again.

* Caller resolved to a unit: an incident is a maintenance request. The candidate request
  ids for one conversation and rule are ``safety_request_id(conversation, rule, n)`` for
  n = 0, 1, 2, ... The escalator takes the first candidate whose request is not terminal:

  - no request yet -> ``report_issue`` starts it; the workflow's emergency path pages the
    on-call chain with escalation timers;
  - an open request (or a merged one whose surviving request is open) -> the detection is
    a follow-up of the incident in progress: its text is signalled to that workflow as a
    ``tenant_message`` (recorded on the timeline and re-run through deterministic safety)
    and no second request is started;
  - a closed request -> the incident is over; move on to the next candidate, which opens a
    new request and pages again.

  Terminal-ness comes from the projection, and from the workflow itself when the request
  exists but has not written its projection yet. REJECT_DUPLICATE still makes a retried
  report with the same id a no-op.
* Unresolved caller (or no workflow service configured): there is no request lifecycle to
  bound the incident, so it is bounded in time. Detections of one rule within
  ``repeat_page_after`` of the incident's first detection share one page; a later detection
  opens a new incident and pages again. A different rule is always a different incident.

Every outbox key (page, staff SMS/e-mail, guidance) and the PagerDuty ``dedup_key`` are
derived from the incident key, so near-duplicate detections and retries are absorbed while a
second incident always pages.

Direct pages
------------
When the caller is unresolved, or the workflow service is unreachable, the first on-call
contact is paged here through the outbox, on the same channels the workflow uses: the pager
*and* the contact's SMS (or e-mail). A pager alone is not enough: with no paging target
configured the page row would wait for a deliverer that never comes.

Workflow outages
----------------
If ``report_issue`` fails, the direct page goes out, the reporter gets the guidance, and a
``handoff.requested`` event (reason ``REPORT_PENDING_REASON``, caused by the
``safety.detected`` event) marks the report as owed. ``retry_pending_reports`` rebuilds the
detection from the conversation log and reports again until a ``request.linked`` event
caused by that detection exists. The log is the durable record, so neither a dead inbox
row nor a call host that went away loses the report.

On text channels the guidance is always sent here, immediately, rather than left to the
workflow: the reply must not depend on Temporal being reachable. The precheck records the
channels that already delivered guidance so the workflow does not repeat it. Everything this
module writes (outbox rows and conversation events) commits in one transaction, and every
key is derived, so running the escalation again for the same detection is a no-op.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Awaitable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal

from relay.conversations.events import (
    HandoffRequested,
    MessageQueued,
    NewEvent,
    RequestLinked,
    SafetyDetected,
)
from relay.conversations.identity import load_parties, normalize_address
from relay.conversations.policy_cache import ActivePolicyCache
from relay.conversations.protocols import Occupancy, PartyRecord
from relay.conversations.store import PgConversationStore, derive_event_id
from relay.domain.enums import (
    Channel,
    ContactKind,
    IssueCategory,
    OutboxChannel,
    PartyKind,
    RequestStage,
    Severity,
)
from relay.domain.errors import ConfigurationError, NotFound, RelayError
from relay.domain.ids import derive_key
from relay.domain.refs import Actor
from relay.integrations.delivery.protocol import (
    EmailPayload,
    NewOutboxMessage,
    PagePayload,
    SmsPayload,
)
from relay.observability import names
from relay.observability.instruments import counter, tracer
from relay.policy.model import Policy
from relay.policy.safety import RuleMatch, SafetyAssessment
from relay.storage.db import Connection
from relay.storage.outbox import enqueue
from relay.workflows.contracts import (
    ContactRoute,
    IssueReport,
    MaintenanceRequestInput,
    SafetyPrecheck,
    TenantMessage,
    WorkflowGateway,
    workflow_id_for,
)

log = logging.getLogger(__name__)

SAFETY_REQUEST_NAMESPACE = uuid.UUID("0c7f6a2e-91d4-4b3a-8e65-2f9b1d7c4a83")
MAX_INCIDENTS = 32
"""Candidate request ids per conversation and rule. Past that many separate incidents of one
kind in one thread, requests are keyed by the triggering input instead (always new)."""
REPORT_PENDING_REASON = "safety_report_pending"
"""``handoff.requested`` reason marking a detection whose request is still owed."""
_ACTOR = Actor.system("safety")

type Relation = Literal["created", "follow_up"]


def safety_request_id(conversation_id: uuid.UUID, rule_id: str, incident: int = 0) -> uuid.UUID:
    """Request id of the ``incident``-th incident of ``rule_id`` in a conversation."""
    if incident == 0:
        return uuid.uuid5(SAFETY_REQUEST_NAMESPACE, derive_key("safety", conversation_id, rule_id))
    return uuid.uuid5(
        SAFETY_REQUEST_NAMESPACE, derive_key("safety", conversation_id, rule_id, incident)
    )


def safety_request_ids(conversation_id: uuid.UUID, rule_id: str) -> list[uuid.UUID]:
    """Every candidate request id of ``rule_id`` incidents in a conversation, in order. The
    agent's ``report_issue`` walks the same list for an emergency, so a report made while
    the escalator is (or was) handling the incident lands on the escalator's request."""
    return [safety_request_id(conversation_id, rule_id, n) for n in range(MAX_INCIDENTS)]


_candidates = safety_request_ids


def _source_request_id(conversation_id: uuid.UUID, rule_id: str, source_key: str) -> uuid.UUID:
    return uuid.uuid5(
        SAFETY_REQUEST_NAMESPACE,
        derive_key("safety", conversation_id, rule_id, "source", source_key),
    )


def safety_event_id(conversation_id: uuid.UUID, source_key: str, rule_id: str) -> uuid.UUID:
    return derive_event_id(conversation_id, "safety", source_key, rule_id)


def _top_rule(assessment: SafetyAssessment) -> RuleMatch:
    return next(m for m in assessment.matches if m.severity is assessment.severity)


def incident_rule(assessment: SafetyAssessment) -> str:
    """The rule that names the incident of a matching assessment (the first match at the
    assessment's severity)."""
    return _top_rule(assessment).rule_id


@dataclass(frozen=True, slots=True)
class Detection:
    portfolio_id: uuid.UUID
    conversation_id: uuid.UUID
    policy: Policy
    policy_version: int
    assessment: SafetyAssessment
    channel: Channel
    description: str
    """What the reporter said or wrote (the issue description for the request)."""
    source_key: str
    """Identifies the triggering input (inbound message id, call turn) for derived ids."""
    occurred_at: datetime
    party: PartyRecord | None = None
    occupancy: Occupancy | None = None
    reporter_address: str | None = None
    """Normalised E.164 phone or e-mail of the reporter, if known."""
    reply_from: str | None = None
    """Our own number the reporter contacted (SMS sender for the guidance text)."""
    turn_id: str | None = None
    guidance_delivered_via: tuple[str, ...] = ()
    trigger_event_id: uuid.UUID | None = None
    """Event id of the ``message.received`` / ``user.utterance`` that triggered the
    detection. Stored as the ``safety.detected`` causation so a pending report can be
    rebuilt from the log."""


@dataclass(frozen=True, slots=True)
class EscalationOutcome:
    rule_id: str
    incident_key: str
    request_id: uuid.UUID | None
    relation: Relation | None
    """``created``: this detection started the request; ``follow_up``: it was signalled to
    the open request of the incident in progress."""
    paged_directly: bool
    guidance_queued: bool
    workflow_error: str | None = None
    """Set when the workflow could not be reached: the direct page was used instead and the
    report is owed (``retry_pending_reports`` creates the request later)."""

    @property
    def workflow_started(self) -> bool | None:
        return None if self.relation is None else self.relation == "created"


@dataclass(frozen=True, slots=True)
class _Known:
    open_target: uuid.UUID | None
    """The request that carries the incident if it is still in progress (the request
    itself, or the open request it was merged into); ``None`` when it is over."""


def _terminal(stage: str | None) -> bool:
    try:
        return stage is None or RequestStage(stage).is_terminal
    except ValueError:
        # Unknown stage: treat the incident as over, so a new report pages rather than being
        # absorbed by a request whose state cannot be interpreted.
        return True


def _outcome_label(outcome: EscalationOutcome, path: str) -> str:
    if outcome.workflow_error is not None:
        return "report_owed"
    if outcome.paged_directly:
        return "direct_page"
    if path == "retry":
        return "report_completed"
    return "created" if outcome.relation == "created" else "follow_up"


class SafetyEscalator:
    def __init__(
        self,
        store: PgConversationStore,
        gateway: WorkflowGateway | None,
        *,
        report_timeout: timedelta = timedelta(seconds=5),
        repeat_page_after: timedelta = timedelta(minutes=30),
    ) -> None:
        self._store = store
        self._gateway = gateway
        self._timeout = report_timeout.total_seconds()
        self._repeat_after = repeat_page_after

    # --- escalation -----------------------------------------------------------------------

    async def escalate(self, d: Detection, *, path: str = "detection") -> EscalationOutcome:
        """Escalate one detection: page, send guidance, report the incident's request.

        ``path`` says what asked for it (``detection``, or ``retry`` from
        ``retry_pending_reports``); it labels the ``safety.escalate`` span and the
        ``relay.safety.escalations`` counter, whose outcome tells a paged-directly or
        still-owed report apart from a normal one."""
        attrs = {
            names.ATTR_CONVERSATION_ID: str(d.conversation_id),
            names.ATTR_CHANNEL: d.channel.value,
            names.ATTR_PATH: path,
        }
        escalations = counter(names.M_SAFETY_ESCALATIONS)
        metric_attrs = {names.ATTR_CHANNEL: d.channel.value, names.ATTR_PATH: path}
        with tracer().start_as_current_span(names.SPAN_SAFETY_ESCALATE, attributes=attrs) as span:
            try:
                outcome = await self._escalate(d)
            except BaseException:
                escalations.add(1, {**metric_attrs, names.ATTR_OUTCOME: "failed"})
                raise
            label = _outcome_label(outcome, path)
            span.set_attribute(names.ATTR_OUTCOME, label)
            escalations.add(1, {**metric_attrs, names.ATTR_OUTCOME: label})
            return outcome

    async def _escalate(self, d: Detection) -> EscalationOutcome:
        if not d.assessment.matches or d.assessment.severity is None:
            raise ValueError("escalate requires a matching safety assessment")
        top = _top_rule(d.assessment)
        rule_id = top.rule_id
        detected_id = safety_event_id(d.conversation_id, d.source_key, rule_id)
        text_channel = d.channel in (Channel.SMS, Channel.EMAIL)
        delivered = set(d.guidance_delivered_via)
        if text_channel:
            delivered.add(d.channel.value)

        resolved_unit = (
            d.party is not None
            and d.party.kind is PartyKind.TENANT
            and d.occupancy is not None
            and self._gateway is not None
        )
        request_id: uuid.UUID | None = None
        relation: Relation | None = None
        error: str | None = None
        token: str | None = None
        if resolved_unit:
            linked = await self._linked(d.conversation_id, detected_id)
            if linked is not None:
                # This detection was already reported (a retry of a completed escalation).
                request_id, relation = linked
            else:
                try:
                    request_id, relation = await self._report(d, rule_id, sorted(delivered))
                except (RelayError, TimeoutError, OSError) as exc:
                    error = f"{type(exc).__name__}: {exc}"
                    log.exception(
                        "workflow unreachable during safety escalation; paging directly",
                        extra={"conversation_id": str(d.conversation_id), "rule_id": rule_id},
                    )
                    token = f"request/{await self._likely_request(d, rule_id)}"
            if request_id is not None:
                token = f"request/{request_id}"

        direct = not resolved_unit or error is not None
        send_guidance = text_channel or direct
        async with self._store.db.transaction() as conn:
            # Serialise escalations of one conversation so that two detections racing on
            # the time-window rule agree on the incident.
            await conn.execute(
                "SELECT 1 FROM conversations WHERE id = $1 FOR UPDATE", d.conversation_id
            )
            if token is None:
                token = await self._window_incident(conn, d, rule_id, detected_id)
            incident = derive_key("safety.incident", d.conversation_id, rule_id, token)
            if direct:
                await self._page(conn, d, incident, pending_report=error is not None)
            queued = await self._guidance(conn, d, incident) if send_guidance else None
            events: list[NewEvent] = [
                NewEvent(
                    event_id=detected_id,
                    channel=d.channel,
                    actor=_ACTOR,
                    occurred_at=d.occurred_at,
                    payload=SafetyDetected(
                        turn_id=d.turn_id,
                        severity=d.assessment.severity,
                        category=top.category,
                        # The top rule first: it names the incident when the log is replayed.
                        rule_ids=[rule_id]
                        + [m.rule_id for m in d.assessment.matches if m.rule_id != rule_id],
                        guidance_key=d.assessment.guidance_key,
                        guidance_delivered=queued is not None or bool(d.guidance_delivered_via),
                    ),
                    causation_id=d.trigger_event_id,
                )
            ]
            if queued is not None:
                events.append(queued)
            if request_id is not None and relation is not None:
                events.append(
                    NewEvent(
                        event_id=derive_event_id(
                            d.conversation_id, "request.linked", d.source_key, rule_id
                        ),
                        channel=Channel.SYSTEM,
                        actor=_ACTOR,
                        occurred_at=d.occurred_at,
                        payload=RequestLinked(
                            request_id=request_id,
                            workflow_id=workflow_id_for(str(request_id)),
                            relation=relation,
                        ),
                        causation_id=detected_id,
                    )
                )
            if error is not None:
                events.append(
                    NewEvent(
                        event_id=derive_event_id(
                            d.conversation_id, "safety.report_pending", d.source_key, rule_id
                        ),
                        channel=Channel.SYSTEM,
                        actor=_ACTOR,
                        occurred_at=d.occurred_at,
                        payload=HandoffRequested(reason=REPORT_PENDING_REASON),
                        causation_id=detected_id,
                    )
                )
            await self._store.append_in(conn, d.conversation_id, events)
        if error is not None:
            log.error(
                "safety report owed: on-call paged directly, request creation will be retried",
                extra={"conversation_id": str(d.conversation_id), "rule_id": rule_id},
            )
        return EscalationOutcome(
            rule_id=rule_id,
            incident_key=incident,
            request_id=request_id,
            relation=relation,
            paged_directly=direct,
            guidance_queued=queued is not None,
            workflow_error=error,
        )

    async def _rpc[T](self, call: Awaitable[T]) -> T:
        async with asyncio.timeout(self._timeout):
            return await call

    async def _linked(
        self, conversation_id: uuid.UUID, detected_id: uuid.UUID
    ) -> tuple[uuid.UUID, Relation] | None:
        async with self._store.db.acquire() as conn:
            payload = await conn.fetchval(
                """
                SELECT payload FROM conversation_events
                WHERE conversation_id = $1 AND kind = 'request.linked' AND causation_id = $2
                LIMIT 1
                """,
                conversation_id,
                detected_id,
            )
        if payload is None:
            return None
        relation: Relation = "follow_up" if payload["relation"] == "follow_up" else "created"
        return uuid.UUID(payload["request_id"]), relation

    async def _known(self, candidates: Sequence[uuid.UUID]) -> dict[uuid.UUID, _Known]:
        async with self._store.db.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT r.id, r.stage, t.id AS target_id, t.stage AS target_stage
                FROM maintenance_requests r
                LEFT JOIN maintenance_requests t ON t.id = r.duplicate_of
                WHERE r.id = ANY($1::uuid[])
                """,
                list(candidates),
            )
        known: dict[uuid.UUID, _Known] = {}
        for row in rows:
            if not _terminal(row["stage"]):
                known[row["id"]] = _Known(row["id"])
            elif row["stage"] == RequestStage.MERGED and not _terminal(row["target_stage"]):
                known[row["id"]] = _Known(row["target_id"])
            else:
                known[row["id"]] = _Known(None)
        return known

    async def _report(
        self, d: Detection, rule_id: str, delivered: Sequence[str]
    ) -> tuple[uuid.UUID, Relation]:
        assert self._gateway is not None
        gateway = self._gateway
        candidates = _candidates(d.conversation_id, rule_id)
        known = await self._known(candidates)
        for rid in candidates:
            state = known.get(rid)
            if state is not None:
                if state.open_target is None:
                    continue  # that incident is over
                if await self._follow_up(d, rule_id, state.open_target):
                    return state.open_target, "follow_up"
                continue  # closed since the projection was read
            report = self._request_input(d, rid, rule_id, delivered)
            outcome = await self._rpc(gateway.report_issue(report))
            if outcome.started:
                return rid, "created"
            # The request exists but has no projection yet: it started moments ago and its
            # first activity has not run, or the projection is behind. Ask the workflow.
            target = await self._open_target_from_workflow(rid)
            if target is not None and await self._follow_up(d, rule_id, target):
                return target, "follow_up"
        # Every candidate is used up; key the request by the triggering input (always new).
        rid = _source_request_id(d.conversation_id, rule_id, d.source_key)
        await self._rpc(gateway.report_issue(self._request_input(d, rid, rule_id, delivered)))
        return rid, "created"

    async def _open_target_from_workflow(self, rid: uuid.UUID) -> uuid.UUID | None:
        assert self._gateway is not None
        try:
            snap = await self._rpc(self._gateway.snapshot(str(rid)))
        except NotFound:
            return None
        except (RelayError, TimeoutError, OSError):
            # The state cannot be read (e.g. no worker is polling to answer the query). A
            # request without a projection has almost certainly just started, and it pages
            # on its own; the follow-up signal does not need a worker.
            log.warning("could not read safety request state", extra={"request_id": str(rid)})
            return rid
        if not _terminal(snap.stage):
            return rid
        if snap.stage == RequestStage.MERGED and snap.duplicate_of:
            target = uuid.UUID(snap.duplicate_of)
            return (await self._known([target])).get(target, _Known(None)).open_target
        return None

    async def _follow_up(self, d: Detection, rule_id: str, target: uuid.UUID) -> bool:
        """Signal the detection to the open request; ``False`` if it closed meanwhile."""
        assert self._gateway is not None
        message = TenantMessage(
            message_id=derive_key("safety.follow_up", d.source_key, rule_id),
            text=d.description,
            channel=d.channel.value,
            received_at=d.occurred_at,
        )
        try:
            await self._rpc(self._gateway.tenant_message(str(target), message))
        except NotFound:
            return False
        return True

    async def _likely_request(self, d: Detection, rule_id: str) -> uuid.UUID:
        """The request the incident most likely maps to when the workflow cannot be asked
        (projection only). Keys the direct page, so repeated detections during one outage
        share it and a retried report lands on the same incident."""
        candidates = _candidates(d.conversation_id, rule_id)
        known = await self._known(candidates)
        for rid in candidates:
            state = known.get(rid)
            if state is None:
                return rid
            if state.open_target is not None:
                return state.open_target
        return _source_request_id(d.conversation_id, rule_id, d.source_key)

    async def _window_incident(
        self, conn: Connection, d: Detection, rule_id: str, detected_id: uuid.UUID
    ) -> str:
        """Time-bounded incident number for a detection that has no request lifecycle.

        Derived from the conversation's own ``safety.detected`` events (top rule first), so
        a retry of the same detection lands on the same incident; ties are broken by log
        order. An incident spans ``repeat_page_after`` from its first detection."""
        rows = await conn.fetch(
            """
            SELECT event_id, occurred_at FROM conversation_events
            WHERE conversation_id = $1 AND kind = 'safety.detected'
              AND payload->'rule_ids'->>0 = $2
            ORDER BY occurred_at, seq
            """,
            d.conversation_id,
            rule_id,
        )
        times: list[tuple[datetime, uuid.UUID]] = [(r["occurred_at"], r["event_id"]) for r in rows]
        if all(eid != detected_id for _, eid in times):
            times.append((d.occurred_at, detected_id))
            times.sort(key=lambda t: t[0])
        n = -1
        start: datetime | None = None
        for at, eid in times:
            if start is None or at - start >= self._repeat_after:
                n += 1
                start = at
            if eid == detected_id:
                return f"window/{n}"
        raise AssertionError("the detection is always part of its own timeline")

    def _request_input(
        self, d: Detection, request_id: uuid.UUID, rule_id: str, delivered: Sequence[str]
    ) -> MaintenanceRequestInput:
        assert d.party is not None
        assert d.occupancy is not None
        severity = d.assessment.severity or Severity.EMERGENCY
        category = d.assessment.category
        phone = d.party.phones[0] if d.party.phones else None
        email = d.party.emails[0] if d.party.emails else None
        if d.reporter_address and d.reporter_address.startswith("+"):
            phone = d.reporter_address
        return MaintenanceRequestInput(
            request_id=str(request_id),
            portfolio_id=str(d.portfolio_id),
            policy_version=d.policy_version,
            tenant_name=d.party.display_name,
            contact=ContactRoute(phone=phone, email=email, preferred="sms" if phone else "email"),
            unit_ref=d.occupancy.unit_ref,
            property_ref=d.occupancy.property_ref,
            unit_label=d.occupancy.unit_label,
            property_label=d.occupancy.property_label,
            issue=IssueReport(
                description=d.description,
                reported_via=d.channel.value,
                reported_at=d.occurred_at,
                category_hint=category.value if category else None,
                source_event_id=d.source_key,
            ),
            conversation_id=str(d.conversation_id),
            tenant_party_id=str(d.party.id),
            tenant_ref=d.party.external_ref,
            safety_precheck=SafetyPrecheck(
                severity=severity.value,
                category=category.value if category else "other",
                rule_ids=[m.rule_id for m in d.assessment.matches] or [rule_id],
                guidance_key=d.assessment.guidance_key,
                guidance_delivered_via=list(delivered),
            ),
        )

    async def _page(
        self, conn: Connection, d: Detection, incident: str, *, pending_report: bool
    ) -> None:
        """Page the first on-call contact on every channel the workflow would use for an
        emergency page: the pager plus SMS (or e-mail), each with its own derived key."""
        step = d.policy.safety.on_call_chain[0]
        contact = d.policy.contacts[step.contact]
        severity = d.assessment.severity or Severity.EMERGENCY
        category = d.assessment.category.value if d.assessment.category else "other"
        who = d.party.display_name if d.party is not None else "an unidentified contact"
        where = (
            f" at {d.occupancy.property_label} unit {d.occupancy.unit_label}"
            if d.occupancy is not None
            else ""
        )
        summary = f"{severity.value.upper()}: {category} reported by {who}{where} via {d.channel}"
        details = {
            "category": category,
            "rule_ids": ",".join(m.rule_id for m in d.assessment.matches),
            "channel": d.channel.value,
            "conversation_id": str(d.conversation_id),
            "detected_at": d.occurred_at.isoformat(),
        }
        if d.reporter_address:
            # The on-call human needs a way to reach the reporter.
            details["reporter_contact"] = d.reporter_address
        note = ""
        if pending_report:
            details["maintenance_request"] = "not yet created: workflow service unavailable"
            note = " No maintenance request yet (workflow service unavailable)."
        messages: list[NewOutboxMessage] = []
        if contact.pager:
            messages.append(
                NewOutboxMessage(
                    portfolio_id=d.portfolio_id,
                    idempotency_key=derive_key("outbox.safety_page", incident, "page"),
                    channel=OutboxChannel.PAGE,
                    recipient=step.contact,
                    payload=PagePayload(
                        dedup_key=incident,
                        severity=severity,
                        summary=summary[:1024],
                        details=details,
                        contact=step.contact,
                    ),
                    conversation_id=d.conversation_id,
                    urgent=True,
                )
            )
        if contact.sms:
            reach = f" Reporter: {d.reporter_address}." if d.reporter_address else ""
            messages.append(
                NewOutboxMessage(
                    portfolio_id=d.portfolio_id,
                    idempotency_key=derive_key("outbox.safety_page", incident, "sms"),
                    channel=OutboxChannel.SMS,
                    recipient=contact.sms,
                    payload=SmsPayload(to=contact.sms, body=f"{summary}.{reach}{note}"[:1600]),
                    conversation_id=d.conversation_id,
                    urgent=True,
                )
            )
        elif contact.email:
            messages.append(
                NewOutboxMessage(
                    portfolio_id=d.portfolio_id,
                    idempotency_key=derive_key("outbox.safety_page", incident, "email"),
                    channel=OutboxChannel.EMAIL,
                    recipient=contact.email,
                    payload=EmailPayload(
                        to=contact.email,
                        subject=summary[:998],
                        text="\n".join(f"{k}: {v}" for k, v in details.items()),
                    ),
                    conversation_id=d.conversation_id,
                    urgent=True,
                )
            )
        if not messages:  # policy validation requires a reachable contact
            raise ConfigurationError("policy", [f"on-call contact {step.contact!r} has no channel"])
        for message in messages:
            await enqueue(conn, message)

    async def _guidance(self, conn: Connection, d: Detection, incident: str) -> NewEvent | None:
        key = d.assessment.guidance_key
        guidance = d.policy.safety.guidance.get(key) if key else None
        address = d.reporter_address
        if guidance is None or address is None:
            return None
        org = d.policy.conversation.organization_name
        outbox_key = derive_key("outbox.safety_guidance", incident, key or "")
        message: NewOutboxMessage
        if address.startswith("+"):
            channel = Channel.SMS
            sender = d.reply_from if d.reply_from and d.reply_from.startswith("+") else None
            message = NewOutboxMessage(
                portfolio_id=d.portfolio_id,
                idempotency_key=outbox_key,
                channel=OutboxChannel.SMS,
                recipient=address,
                payload=SmsPayload(to=address, body=guidance.sms, from_number=sender),
                conversation_id=d.conversation_id,
                urgent=True,
            )
        else:
            channel = Channel.EMAIL
            message = NewOutboxMessage(
                portfolio_id=d.portfolio_id,
                idempotency_key=outbox_key,
                channel=OutboxChannel.EMAIL,
                recipient=address,
                payload=EmailPayload(
                    to=address, subject=f"Safety guidance from {org}", text=guidance.sms
                ),
                conversation_id=d.conversation_id,
                urgent=True,
            )
        result = await enqueue(conn, message)
        return NewEvent(
            event_id=derive_event_id(d.conversation_id, "safety.guidance", incident, key or ""),
            channel=channel,
            actor=_ACTOR,
            occurred_at=d.occurred_at,
            payload=MessageQueued(
                outbox_id=result.id,
                channel=channel,
                recipient=address,
                body=guidance.sms,
                purpose="emergency_guidance",
            ),
        )

    # --- owed reports -----------------------------------------------------------------------

    async def retry_pending_reports(
        self,
        policies: ActivePolicyCache,
        *,
        now: datetime,
        horizon: timedelta = timedelta(days=7),
        limit: int = 20,
    ) -> int:
        """Report detections whose request is owed (the workflow service was unreachable).

        Pending = a ``handoff.requested`` marker with ``REPORT_PENDING_REASON`` whose
        ``safety.detected`` cause has no ``request.linked`` event yet. Each is rebuilt from
        the log and escalated again; the page and guidance keys of its incident are already
        used, so the retry only creates (or follows up) the request. Safe to run from
        several workers: a session advisory lock per detection keeps them apart. Returns how
        many reports were completed."""
        if self._gateway is None:
            return 0
        async with self._store.db.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT h.conversation_id, c.portfolio_id, c.party_id,
                       s.event_id AS detected_id, s.channel, s.payload AS detected,
                       s.occurred_at, s.causation_id AS trigger_id,
                       t.kind AS trigger_kind, t.payload AS trigger
                FROM conversation_events h
                JOIN conversation_events s ON s.event_id = h.causation_id
                JOIN conversations c ON c.id = h.conversation_id
                LEFT JOIN conversation_events t ON t.event_id = s.causation_id
                WHERE h.kind = 'handoff.requested' AND h.payload->>'reason' = $1
                  AND h.occurred_at >= $2
                  AND NOT EXISTS (
                      SELECT 1 FROM conversation_events l
                      WHERE l.conversation_id = h.conversation_id
                        AND l.kind = 'request.linked' AND l.causation_id = s.event_id)
                ORDER BY h.occurred_at
                LIMIT $3
                """,
                REPORT_PENDING_REASON,
                now - horizon,
                limit,
            )
        completed = 0
        for row in rows:
            async with self._store.db.acquire() as lock_conn:
                lock = f"safety-report:{row['detected_id']}"
                got = await lock_conn.fetchval(
                    "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", lock
                )
                if not got:
                    continue
                try:
                    detection = await self._rebuild(row, policies)
                    if detection is None:
                        continue
                    outcome = await self.escalate(detection, path="retry")
                    if outcome.workflow_error is None and outcome.request_id is not None:
                        completed += 1
                        log.info(
                            "owed safety report completed",
                            extra={
                                "conversation_id": str(row["conversation_id"]),
                                "request_id": str(outcome.request_id),
                            },
                        )
                finally:
                    await lock_conn.execute(
                        "SELECT pg_advisory_unlock(hashtextextended($1, 0))", lock
                    )
        return completed

    async def _rebuild(self, row: Any, policies: ActivePolicyCache) -> Detection | None:
        conversation_id: uuid.UUID = row["conversation_id"]
        ctx = {"conversation_id": str(conversation_id), "event_id": str(row["detected_id"])}
        detected = row["detected"]
        trigger = row["trigger"]
        if trigger is None or row["party_id"] is None or not detected["rule_ids"]:
            log.warning("owed safety report cannot be rebuilt from the log", extra=ctx)
            return None
        channel = Channel(row["channel"])
        async with self._store.db.acquire() as conn:
            parties = await load_parties(conn, [row["party_id"]])
            if row["trigger_kind"] == "user.utterance":
                description = str(trigger["text"])
                source_key = f"{trigger['call_session_id']}/{trigger['turn_id']}"
                addresses = await conn.fetchrow(
                    "SELECT from_address, to_address FROM call_sessions WHERE id = $1",
                    uuid.UUID(str(trigger["call_session_id"])),
                )
                kind = ContactKind.PHONE
            elif row["trigger_kind"] == "message.received":
                subject = trigger.get("subject")
                description = f"{subject}\n{trigger['body']}" if subject else str(trigger["body"])
                source_key = str(trigger["inbound_message_id"])
                addresses = await conn.fetchrow(
                    "SELECT from_address, to_address FROM inbound_messages WHERE id = $1",
                    uuid.UUID(source_key),
                )
                kind = ContactKind.PHONE if channel is Channel.SMS else ContactKind.EMAIL
            else:
                log.warning("owed safety report has an unexpected trigger", extra=ctx)
                return None
        rule_ids = [str(r) for r in detected["rule_ids"]]
        if safety_event_id(conversation_id, source_key, rule_ids[0]) != row["detected_id"]:
            log.warning("owed safety report does not match its detection", extra=ctx)
            return None
        party = parties[0] if parties else None
        active = party.active_occupancies if party is not None else ()
        if party is None or not active:
            log.warning("owed safety report: the reporter no longer has a unit", extra=ctx)
            return None
        try:
            policy = await policies.get_active(row["portfolio_id"])
        except NotFound:
            log.warning("owed safety report: no active policy", extra=ctx)
            return None
        severity = Severity(detected["severity"])
        category = IssueCategory(detected["category"])
        guidance_key = detected.get("guidance_key")
        reporter = (
            normalize_address(kind, addresses["from_address"])
            if addresses and addresses["from_address"]
            else None
        )
        reply_from = (
            normalize_address(ContactKind.PHONE, addresses["to_address"])
            if addresses and addresses["to_address"] and kind is ContactKind.PHONE
            else None
        )
        # The first attempt took the direct path, which sent the written guidance whenever
        # there was guidance and an address; the workflow must not send it again.
        delivered: list[str] = []
        if channel is Channel.VOICE and detected.get("guidance_delivered"):
            delivered.append("voice")
        if guidance_key in policy.policy.safety.guidance and reporter is not None:
            delivered.append("sms" if reporter.startswith("+") else "email")
        return Detection(
            portfolio_id=row["portfolio_id"],
            conversation_id=conversation_id,
            policy=policy.policy,
            policy_version=policy.version,
            assessment=SafetyAssessment(
                severity=severity,
                category=category,
                matches=tuple(
                    RuleMatch(rule_id, category, severity, "", guidance_key) for rule_id in rule_ids
                ),
                guidance_key=guidance_key,
            ),
            channel=channel,
            description=description,
            source_key=source_key,
            occurred_at=row["occurred_at"],
            party=party,
            # Escalation only reports for a caller resolved to a single active occupancy.
            occupancy=active[0],
            reporter_address=reporter,
            reply_from=reply_from,
            turn_id=detected.get("turn_id"),
            guidance_delivered_via=tuple(delivered),
            trigger_event_id=row["trigger_id"],
        )


__all__ = [
    "MAX_INCIDENTS",
    "REPORT_PENDING_REASON",
    "Detection",
    "EscalationOutcome",
    "SafetyEscalator",
    "incident_rule",
    "safety_event_id",
    "safety_request_id",
    "safety_request_ids",
]
