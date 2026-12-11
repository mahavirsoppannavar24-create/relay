"""Test doubles and seeding helpers for the conversations package (tests only)."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from relay.conversations.events import AssistantUtterance, MessageQueued, NewEvent, StoredEvent
from relay.conversations.protocols import ConversationContext
from relay.conversations.store import PgConversationStore, derive_event_id
from relay.dialogue.types import Message
from relay.domain.enums import ActorKind, Channel, OutboxChannel, RequestStage
from relay.domain.errors import CapabilityUnavailable, NotFound, ProviderError
from relay.domain.ids import derive_key, new_uuid7
from relay.domain.refs import Actor, ExternalRef
from relay.integrations.delivery.protocol import NewOutboxMessage, SmsPayload
from relay.integrations.pms.protocol import (
    LeaseRecord,
    OpenWorkItem,
    PropertyRecord,
    ServiceRequestDraft,
    TenantRecord,
    UnitRecord,
    VendorRecord,
    WorkOrderDraft,
    WorkUpdate,
)
from relay.policy import store as policy_store
from relay.policy.model import Policy
from relay.realtime.contracts import (
    EndCause,
    SessionEvent,
    SessionReport,
    VoiceSessionConfig,
    VoiceSessionContext,
    VoiceSessionDependencies,
)
from relay.realtime.protocols import CallInfo, StopReason, TransportEvent
from relay.storage.db import Database
from relay.storage.outbox import enqueue
from relay.workflows.contracts import (
    CompletionReport,
    ContractorResponse,
    MaintenanceRequestInput,
    ReportOutcome,
    RequestSnapshot,
    SlotSelection,
    VerificationResponse,
    workflow_id_for,
)

EXAMPLE_POLICY = (
    Path(__file__).resolve().parents[2] / "examples" / "policy" / "portfolio.example.yaml"
)
SMS_NUMBER = "+15555550199"
VOICE_NUMBER = "+15555550198"
EMAIL_ADDRESS = "maintenance@example.com"
T0 = datetime(2026, 12, 10, 15, 0, tzinfo=UTC)


class FixedClock:
    def __init__(self, now: datetime = T0) -> None:
        self._now = now
        self._mono = 1000.0

    def now(self) -> datetime:
        return self._now

    def monotonic(self) -> float:
        return self._mono

    def advance(self, delta: timedelta) -> None:
        self._now += delta
        self._mono += delta.total_seconds()


@dataclass
class Seeded:
    portfolio_id: uuid.UUID
    policy: Policy
    policy_version: int


async def seed_portfolio(db: Database) -> Seeded:
    pid = uuid.uuid4()
    async with db.transaction() as conn:
        await conn.execute(
            "INSERT INTO portfolios (id, slug, display_name) VALUES ($1, 'example-portfolio', "
            "'Example')",
            pid,
        )
        version, _ = await policy_store.publish(
            conn,
            pid,
            EXAMPLE_POLICY.read_text(encoding="utf-8"),
            published_by="test",
            activate=True,
        )
        for channel, address in (
            ("sms", SMS_NUMBER),
            ("voice", VOICE_NUMBER),
            ("email", EMAIL_ADDRESS),
        ):
            await conn.execute(
                "INSERT INTO channel_endpoints (channel, address, portfolio_id, provider) "
                "VALUES ($1, $2, $3, 'test')",
                channel,
                address,
                pid,
            )
    return Seeded(pid, version.policy, version.version)


async def seed_tenant(
    db: Database,
    portfolio_id: uuid.UUID,
    *,
    name: str,
    phone: str,
    units: Sequence[tuple[str, str]] = (("Unit 4B", "Elm Court, 120 Elm Street"),),
    kind: str = "tenant",
    external_ref: str | None = None,
) -> uuid.UUID:
    party_id = new_uuid7()
    async with db.transaction() as conn:
        await conn.execute(
            "INSERT INTO parties (id, portfolio_id, kind, display_name, external_ref) "
            "VALUES ($1, $2, $3, $4, $5)",
            party_id,
            portfolio_id,
            kind,
            name,
            external_ref or f"pms:{kind}:{party_id.hex[-10:]}",
        )
        await conn.execute(
            "INSERT INTO contact_points (portfolio_id, kind, address, party_id, source) "
            "VALUES ($1, 'phone', $2, $3, 'operator')",
            portfolio_id,
            phone,
            party_id,
        )
        for i, (unit, prop) in enumerate(units if kind == "tenant" else ()):
            await conn.execute(
                "INSERT INTO occupancies (party_id, lease_ref, unit_ref, property_ref, "
                "unit_label, property_label, status) VALUES ($1, $2, $3, $4, $5, $6, 'active')",
                party_id,
                f"pms:lease:{party_id.hex[-10:]}{i}",
                f"pms:unit:{party_id.hex[-10:]}{i}",
                "pms:property:100",
                unit,
                prop,
            )
    return party_id


async def seed_prompt(
    db: Database,
    portfolio_id: uuid.UUID,
    party_id: uuid.UUID,
    *,
    kind: str,
    code: str | None = None,
    options: int = 0,
    request_id: uuid.UUID | None = None,
    created_at: datetime = T0 - timedelta(hours=1),
) -> tuple[uuid.UUID, uuid.UUID]:
    prompt_id = new_uuid7()
    rid = request_id or uuid.uuid4()
    opts = [
        {
            "label": f"window {i + 1}",
            "start": (T0 + timedelta(days=1, hours=4 * i)).isoformat(),
            "end": (T0 + timedelta(days=1, hours=4 * i + 4)).isoformat(),
        }
        for i in range(options)
    ]
    async with db.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO pending_prompts (id, portfolio_id, party_id, request_id, kind, code,
                                         options, created_at, expires_at, idempotency_key)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            """,
            prompt_id,
            portfolio_id,
            party_id,
            rid,
            kind,
            code,
            opts,
            created_at,
            T0 + timedelta(days=2),
            f"prompt/{prompt_id}",
        )
    return prompt_id, rid


async def seed_request(
    db: Database,
    portfolio_id: uuid.UUID,
    *,
    unit_ref: str,
    request_id: uuid.UUID | None = None,
    vendor_ref: str | None = None,
    stage: str = "scheduling",
    title: str = "Dishwasher not draining",
    duplicate_of: uuid.UUID | None = None,
) -> uuid.UUID:
    rid = request_id or uuid.uuid4()
    async with db.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO maintenance_requests (id, portfolio_id, workflow_id, unit_ref,
                property_ref, category, severity, stage, title, description, policy_version,
                assigned_vendor_ref, duplicate_of)
            VALUES ($1, $2, $3, $4, 'pms:property:100', 'appliance', 'routine', $5, $6, $6, 1,
                    $7, $8)
            """,
            rid,
            portfolio_id,
            workflow_id_for(str(rid)),
            unit_ref,
            stage,
            title,
            vendor_ref,
            duplicate_of,
        )
    return rid


async def record_sms(
    db: Database,
    portfolio_id: uuid.UUID,
    *,
    body: str,
    from_number: str,
    to_number: str = SMS_NUMBER,
    received_at: datetime = T0,
) -> uuid.UUID:
    msg_id = new_uuid7()
    async with db.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO inbound_messages (id, portfolio_id, provider, provider_message_id,
                                          channel, from_address, to_address, body, received_at)
            VALUES ($1, $2, 'twilio', $3, 'sms', $4, $5, $6, $7)
            """,
            msg_id,
            portfolio_id,
            f"SM{msg_id.hex}",
            from_number,
            to_number,
            body,
            received_at,
        )
    return msg_id


async def outbox_rows(db: Database) -> list[Any]:
    async with db.acquire() as conn:
        return list(
            await conn.fetch(
                "SELECT channel, recipient, payload, idempotency_key FROM outbox "
                "ORDER BY created_at, id"
            )
        )


# --- PMS ---------------------------------------------------------------------------------


@dataclass
class FakePMS:
    tenants: list[TenantRecord] = field(default_factory=list)
    leases: dict[ExternalRef, list[LeaseRecord]] = field(default_factory=dict)
    units: dict[ExternalRef, UnitRecord] = field(default_factory=dict)
    properties: dict[ExternalRef, PropertyRecord] = field(default_factory=dict)
    vendors: list[VendorRecord] = field(default_factory=list)
    available: bool = True
    calls: list[str] = field(default_factory=list)

    @property
    def system(self) -> str:
        return "pms"

    def _check(self, name: str) -> None:
        self.calls.append(name)
        if not self.available:
            raise ProviderError("pms", "connection refused", retryable=True)

    async def find_tenants(
        self, *, phone: str | None = None, email: str | None = None
    ) -> Sequence[TenantRecord]:
        self._check("find_tenants")
        return [t for t in self.tenants if phone in t.phones or email in t.emails]

    async def leases_for_tenant(self, tenant_ref: ExternalRef) -> Sequence[LeaseRecord]:
        self._check("leases_for_tenant")
        return self.leases.get(tenant_ref, [])

    async def get_unit(self, unit_ref: ExternalRef) -> UnitRecord:
        self._check("get_unit")
        return self.units[unit_ref]

    async def get_property(self, property_ref: ExternalRef) -> PropertyRecord:
        self._check("get_property")
        return self.properties[property_ref]

    async def get_vendor(self, vendor_ref: ExternalRef) -> VendorRecord:
        self._check("get_vendor")
        return next(v for v in self.vendors if v.ref == vendor_ref)

    async def list_vendors(self) -> Sequence[VendorRecord]:
        self._check("list_vendors")
        return list(self.vendors)

    async def open_work_for_unit(self, unit_ref: ExternalRef) -> Sequence[OpenWorkItem]:
        return []

    async def create_service_request(self, draft: ServiceRequestDraft) -> ExternalRef:
        raise AssertionError("not used by identity resolution")

    async def create_work_order(self, draft: WorkOrderDraft) -> ExternalRef:
        raise AssertionError("not used by identity resolution")

    async def update_service_request(self, ref: ExternalRef, update: WorkUpdate) -> None:
        raise AssertionError("not used by identity resolution")

    async def update_work_order(self, ref: ExternalRef, update: WorkUpdate) -> None:
        raise AssertionError("not used by identity resolution")


# --- workflow gateway ----------------------------------------------------------------------


class FakeGateway:
    """Records calls; deduplicates signals by id the way the workflow does.

    Mirrors the Temporal gateway's id reuse policy (REJECT_DUPLICATE): a report for an id
    that was ever started -- running or closed -- returns ``started=False``. ``close``
    moves a request to a terminal stage; signals to it then raise ``NotFound``."""

    def __init__(self) -> None:
        self.reports: list[MaintenanceRequestInput] = []
        self.signals: list[tuple[str, str, object]] = []
        self.stages: dict[str, str] = {}
        self.fail_reports: Exception | None = None
        self.fail_snapshots: Exception | None = None
        self.crash_after_signal = 0

    def signal_ids(self) -> set[str]:
        return {sid for _, sid, _ in self.signals}

    def started(self) -> list[MaintenanceRequestInput]:
        seen: set[str] = set()
        out = []
        for r in self.reports:
            if r.request_id not in seen:
                seen.add(r.request_id)
                out.append(r)
        return out

    def close(self, request_id: str, stage: str = "closed") -> None:
        self.stages[request_id] = stage

    async def report_issue(self, request: MaintenanceRequestInput) -> ReportOutcome:
        if self.fail_reports is not None:
            raise self.fail_reports
        started = request.request_id not in self.stages
        if started:
            self.stages[request.request_id] = "awaiting_emergency_ack"
        self.reports.append(request)
        return ReportOutcome(request.request_id, workflow_id_for(request.request_id), started)

    async def _signal(self, request_id: str, signal_id: str, payload: object) -> None:
        if request_id in self.stages and RequestStage(self.stages[request_id]).is_terminal:
            raise NotFound(f"maintenance request {request_id} not found")
        self.signals.append((request_id, signal_id, payload))
        if self.crash_after_signal:
            self.crash_after_signal -= 1
            raise ConnectionResetError("simulated crash after the signal was delivered")

    async def tenant_message(self, request_id: str, message: Any) -> None:
        await self._signal(request_id, message.message_id, message)

    async def contractor_response(self, request_id: str, response: ContractorResponse) -> None:
        await self._signal(request_id, response.response_id, response)

    async def slot_selected(self, request_id: str, selection: SlotSelection) -> None:
        await self._signal(request_id, selection.selection_id, selection)

    async def completion_reported(self, request_id: str, report: CompletionReport) -> None:
        await self._signal(request_id, report.report_id, report)

    async def verification_response(self, request_id: str, response: VerificationResponse) -> None:
        await self._signal(request_id, response.response_id, response)

    async def decide_approval(self, request_id: str, decision: Any) -> Any:
        raise AssertionError("not used")

    async def acknowledge_emergency(self, request_id: str, ack: Any) -> Any:
        raise AssertionError("not used")

    async def cancel(self, request_id: str, command: Any) -> Any:
        raise AssertionError("not used")

    async def reschedule(self, request_id: str, command: Any) -> Any:
        raise AssertionError("not used")

    async def assign_vendor(self, request_id: str, command: Any) -> Any:
        raise AssertionError("not used")

    async def snapshot(self, request_id: str) -> RequestSnapshot:
        if self.fail_snapshots is not None:
            raise self.fail_snapshots
        if request_id not in self.stages:
            raise NotFound(f"maintenance request {request_id} not found")
        return RequestSnapshot(
            request_id=request_id,
            workflow_id=workflow_id_for(request_id),
            stage=self.stages[request_id],
            severity="emergency",
            category="gas",
            title="",
            policy_version=1,
        )


# --- text responder / summarizer / prompt builder ----------------------------------------------


class RecordingResponder:
    """Behaves like the real responder's persistence contract: one outbox reply and one
    assistant utterance per trigger event id, however often it is invoked."""

    def __init__(self, store: PgConversationStore, *, unavailable: bool = False) -> None:
        self._store = store
        self.unavailable = unavailable
        self.calls: list[tuple[ConversationContext, StoredEvent]] = []

    async def respond(self, *, context: ConversationContext, trigger: StoredEvent) -> None:
        self.calls.append((context, trigger))
        if self.unavailable:
            raise CapabilityUnavailable("dialogue", "missing RELAY_ANTHROPIC__API_KEY")
        payload = trigger.payload
        assert hasattr(payload, "from_address")
        to = payload.from_address
        text = "Thanks, could you tell me more about the problem?"
        async with self._store.db.transaction() as conn:
            result = await enqueue(
                conn,
                NewOutboxMessage(
                    portfolio_id=context.portfolio_id,
                    idempotency_key=derive_key("test.reply", trigger.event_id),
                    channel=OutboxChannel.SMS,
                    recipient=to,
                    payload=SmsPayload(to=to, body=text),
                    conversation_id=context.conversation_id,
                ),
            )
            await self._store.append_in(
                conn,
                context.conversation_id,
                [
                    NewEvent(
                        event_id=derive_event_id(trigger.event_id, "reply"),
                        channel=trigger.channel,
                        actor=Actor(ActorKind.AGENT, "text-agent"),
                        occurred_at=trigger.occurred_at,
                        payload=AssistantUtterance(
                            turn_id=str(trigger.event_id),
                            generated_text=text,
                            heard_text=text,
                            interrupted=False,
                        ),
                    ),
                    NewEvent(
                        event_id=derive_event_id(trigger.event_id, "reply.queued"),
                        channel=trigger.channel,
                        actor=Actor(ActorKind.AGENT, "text-agent"),
                        occurred_at=trigger.occurred_at,
                        payload=MessageQueued(
                            outbox_id=result.id,
                            channel=Channel.SMS,
                            recipient=to,
                            body=text,
                            purpose="dialogue_reply",
                        ),
                    ),
                ],
            )


class RecordingSummarizer:
    def __init__(self) -> None:
        self.calls: list[tuple[str | None, int]] = []

    async def __call__(self, previous: str | None, messages: Sequence[Message]) -> str:
        self.calls.append((previous, len(messages)))
        return f"{previous or ''}[{len(messages)} messages]"


class StaticPromptBuilder:
    def __init__(self) -> None:
        self.contexts: list[ConversationContext] = []

    def build(self, *, policy: Policy, context: ConversationContext) -> str:
        self.contexts.append(context)
        return f"You are the maintenance assistant for {policy.conversation.organization_name}."


# --- voice -----------------------------------------------------------------------------------


class FakeTransport:
    def __init__(self, call: CallInfo) -> None:
        self._call = call
        self.hangups = 0
        self.closed = 0

    @property
    def carrier(self) -> str:
        return self._call.carrier

    @property
    def call(self) -> CallInfo:
        return self._call

    def events(self) -> AsyncIterator[TransportEvent]:
        return _no_events()

    async def send_audio(self, frame: Any) -> None:
        raise AssertionError("not used")

    async def send_mark(self, name: str) -> None:
        raise AssertionError("not used")

    async def clear(self) -> None:
        raise AssertionError("not used")

    async def hangup(self) -> None:
        self.hangups += 1

    async def close(self) -> None:
        self.closed += 1


async def _no_events() -> AsyncIterator[TransportEvent]:
    events: tuple[TransportEvent, ...] = ()
    for event in events:
        yield event


class ScriptedRunner:
    """``VoiceSessionRunner`` double: feeds scripted session events to the observer."""

    def __init__(
        self,
        events: Sequence[SessionEvent],
        *,
        stop: StopReason = StopReason.CALLER_HANGUP,
        raises: Exception | None = None,
        provider_failure: bool = False,
        duration_s: float = 42.5,
        ended_by: EndCause | None = None,
    ) -> None:
        self._events = list(events)
        self._ended_by = ended_by
        self._duration_s = duration_s
        self._stop = stop
        self._raises = raises
        self._provider_failure = provider_failure
        self.contexts: list[VoiceSessionContext] = []

    async def run(
        self,
        deps: VoiceSessionDependencies,
        context: VoiceSessionContext,
        config: VoiceSessionConfig,
    ) -> SessionReport:
        self.contexts.append(context)
        for event in self._events:
            await deps.observer.on_event(event)
        if self._raises is not None:
            raise self._raises
        turns = sum(1 for e in self._events if type(e).__name__ == "UserTurnCommitted")
        return SessionReport(
            deps.transport.call,
            self._stop,
            turns,
            1,
            self._duration_s,
            provider_failure=self._provider_failure,
            ended_by=self._ended_by,
        )
