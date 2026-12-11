"""In-memory test doubles for the agent package's collaborators (test code only)."""

from __future__ import annotations

import dataclasses
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

from relay.agent.readmodel import OpenPrompt
from relay.conversations.events import NewEvent, StoredEvent
from relay.conversations.protocols import (
    CallerFacts,
    ConversationContext,
    ConversationRecord,
    IdentityResolution,
    Occupancy,
    PartyRecord,
    RequestSummary,
    ResolutionStatus,
)
from relay.dialogue.types import Message
from relay.domain.enums import Channel, ContactKind, PartyKind
from relay.domain.errors import NotFound
from relay.policy.loader import load_policy_file
from relay.policy.model import Policy
from relay.policy.store import PolicyVersion
from relay.storage.db import Connection
from relay.workflows.contracts import (
    ApprovalDecision,
    AssignVendorCommand,
    CancelCommand,
    CommandResult,
    CompletionReport,
    ContractorResponse,
    EmergencyAck,
    MaintenanceRequestInput,
    ReportOutcome,
    RequestSnapshot,
    RescheduleCommand,
    SlotSelection,
    TenantMessage,
    VerificationResponse,
    workflow_id_for,
)

EXAMPLE_POLICY = (
    Path(__file__).resolve().parents[2] / "examples" / "policy" / "portfolio.example.yaml"
)


def example_policy() -> Policy:
    return load_policy_file(EXAMPLE_POLICY)


def policy_version(portfolio_id: uuid.UUID, version: int = 3) -> PolicyVersion:
    return PolicyVersion(
        portfolio_id=portfolio_id,
        version=version,
        sha256="0" * 64,
        policy=example_policy(),
        published_by="test",
        published_at=datetime(2026, 1, 1, tzinfo=UTC),
        is_active=True,
    )


class FixedClock:
    def __init__(self, now: datetime) -> None:
        self._now = now

    def now(self) -> datetime:
        return self._now

    def monotonic(self) -> float:
        return 0.0


# --- parties --------------------------------------------------------------------------------------


def occupancy(unit: str, prop: str = "100", *, status: str = "active") -> Occupancy:
    return Occupancy(
        lease_ref=f"pms:lease:{unit}",
        unit_ref=f"pms:unit:{unit}",
        property_ref=f"pms:property:{prop}",
        unit_label=f"Unit {unit}",
        property_label=f"{prop} Example Street",
        status=status,
    )


def party(
    portfolio_id: uuid.UUID,
    name: str,
    *occupancies: Occupancy,
    phone: str = "+15555550142",
    email: str | None = None,
) -> PartyRecord:
    return PartyRecord(
        id=uuid.uuid5(uuid.NAMESPACE_URL, f"party/{name}"),
        portfolio_id=portfolio_id,
        kind=PartyKind.TENANT,
        display_name=name,
        external_ref=f"pms:tenant:{name.lower().replace(' ', '-')}",
        phones=(phone,),
        emails=(email,) if email else (),
        occupancies=occupancies,
    )


def resolved(p: PartyRecord) -> IdentityResolution:
    return IdentityResolution(
        ResolutionStatus.RESOLVED, p, (p,), p.active_occupancies[0], method="phone:cache"
    )


def ambiguous(*parties: PartyRecord) -> IdentityResolution:
    return IdentityResolution(ResolutionStatus.AMBIGUOUS, None, parties, None, method="phone:cache")


UNKNOWN = IdentityResolution(ResolutionStatus.UNKNOWN, None, (), None, method="phone:pms")


class FakeIdentityResolver:
    def __init__(self, by_address: dict[str, IdentityResolution]) -> None:
        self._by_address = by_address
        self.narrow_calls: list[str] = []

    async def resolve(
        self, *, portfolio_id: uuid.UUID, kind: ContactKind, address: str
    ) -> IdentityResolution:
        return self._by_address.get(address, UNKNOWN)

    async def narrow(self, resolution: IdentityResolution, *, stated: str) -> IdentityResolution:
        self.narrow_calls.append(stated)
        stated_l = stated.lower()
        matches = [
            (p, o)
            for p in resolution.candidates
            for o in p.active_occupancies
            if o.unit_label.lower().removeprefix("unit ") in stated_l.split()
        ]
        if len(matches) != 1:
            return resolution
        p, o = matches[0]
        return IdentityResolution(ResolutionStatus.RESOLVED, p, (p,), o, method="stated_unit")


# --- conversation store ---------------------------------------------------------------------------


@dataclass
class FakeConversationStore:
    records: dict[uuid.UUID, ConversationRecord] = field(default_factory=dict)
    events: dict[uuid.UUID, list[StoredEvent]] = field(default_factory=dict)
    attached: list[tuple[uuid.UUID, uuid.UUID]] = field(default_factory=list)
    fail_appends_of: set[str] = field(default_factory=set)

    def open(
        self,
        portfolio_id: uuid.UUID,
        origin_address: str,
        *,
        party_id: uuid.UUID | None = None,
        conversation_id: uuid.UUID | None = None,
    ) -> ConversationRecord:
        now = datetime(2027, 1, 15, 15, 0, tzinfo=UTC)
        record = ConversationRecord(
            id=conversation_id or uuid.uuid4(),
            portfolio_id=portfolio_id,
            party_id=party_id,
            origin_address=origin_address,
            status="open",
            opened_at=now,
            last_event_at=now,
            last_seq=0,
            summary=None,
            summary_through_seq=0,
        )
        self.records[record.id] = record
        self.events[record.id] = []
        return record

    async def open_or_continue(self, **_: object) -> tuple[ConversationRecord, bool]:
        raise AssertionError("not used by the agent")

    async def get(self, conversation_id: uuid.UUID) -> ConversationRecord:
        try:
            return self.records[conversation_id]
        except KeyError:
            raise NotFound(f"conversation {conversation_id}") from None

    async def append(
        self, conversation_id: uuid.UUID, events: Sequence[NewEvent]
    ) -> list[StoredEvent]:
        log = self.events[conversation_id]
        out: list[StoredEvent] = []
        for event in events:
            if event.kind in self.fail_appends_of:
                raise ConnectionError("injected append failure")
            existing = next((e for e in log if e.event_id == event.event_id), None)
            if existing is not None:
                out.append(existing)
                continue
            stored = StoredEvent(
                **event.model_dump(),
                conversation_id=conversation_id,
                seq=len(log) + 1,
                recorded_at=event.occurred_at,
            )
            log.append(stored)
            out.append(stored)
        record = self.records[conversation_id]
        self.records[conversation_id] = dataclasses.replace(record, last_seq=len(log))
        return out

    async def read(
        self, conversation_id: uuid.UUID, *, after_seq: int = 0, limit: int = 500
    ) -> list[StoredEvent]:
        return [e for e in self.events[conversation_id] if e.seq > after_seq][:limit]

    async def attach_party(self, conversation_id: uuid.UUID, party_id: uuid.UUID) -> None:
        self.attached.append((conversation_id, party_id))
        record = self.records[conversation_id]
        self.records[conversation_id] = dataclasses.replace(record, party_id=party_id)

    async def set_summary(
        self,
        conversation_id: uuid.UUID,
        summary: str,
        *,
        through_seq: int,
        expected_previous_through_seq: int,
    ) -> bool:
        raise AssertionError("not used by the agent")

    def of_kind(self, conversation_id: uuid.UUID, kind: str) -> list[StoredEvent]:
        return [e for e in self.events[conversation_id] if e.kind == kind]


class FakeTransactionalConversationStore(FakeConversationStore):
    """Also offers ``append_in``; records which connection was used."""

    def __init__(self) -> None:
        super().__init__()
        self.transactional_appends: list[Connection] = []

    async def append_in(
        self, conn: Connection, conversation_id: uuid.UUID, events: Sequence[NewEvent]
    ) -> list[StoredEvent]:
        self.transactional_appends.append(conn)
        return await self.append(conversation_id, events)


# --- workflow gateway -----------------------------------------------------------------------------


class FakeWorkflowGateway:
    """Models Temporal's REJECT_DUPLICATE id policy for ``report_issue``."""

    def __init__(self) -> None:
        self.started: dict[str, MaintenanceRequestInput] = {}
        self.report_calls: list[MaintenanceRequestInput] = []
        self.messages: list[tuple[str, TenantMessage]] = []
        self.selections: list[tuple[str, SlotSelection]] = []
        self.snapshots: dict[str, RequestSnapshot] = {}
        self.unavailable = False

    async def report_issue(self, request: MaintenanceRequestInput) -> ReportOutcome:
        if self.unavailable:
            from relay.domain.errors import CapabilityUnavailable

            raise CapabilityUnavailable("workflows", "temporal unreachable")
        self.report_calls.append(request)
        started = request.request_id not in self.started
        self.started.setdefault(request.request_id, request)
        return ReportOutcome(request.request_id, workflow_id_for(request.request_id), started)

    async def tenant_message(self, request_id: str, message: TenantMessage) -> None:
        self.messages.append((request_id, message))

    async def slot_selected(self, request_id: str, selection: SlotSelection) -> None:
        self.selections.append((request_id, selection))

    async def snapshot(self, request_id: str) -> RequestSnapshot:
        try:
            return self.snapshots[request_id]
        except KeyError:
            raise NotFound(request_id) from None

    async def contractor_response(self, request_id: str, response: ContractorResponse) -> None:
        raise AssertionError("not used by the agent")

    async def completion_reported(self, request_id: str, report: CompletionReport) -> None:
        raise AssertionError("not used by the agent")

    async def verification_response(self, request_id: str, response: VerificationResponse) -> None:
        raise AssertionError("not used by the agent")

    async def decide_approval(self, request_id: str, decision: ApprovalDecision) -> CommandResult:
        raise AssertionError("not used by the agent")

    async def acknowledge_emergency(self, request_id: str, ack: EmergencyAck) -> CommandResult:
        raise AssertionError("not used by the agent")

    async def cancel(self, request_id: str, command: CancelCommand) -> CommandResult:
        raise AssertionError("not used by the agent")

    async def reschedule(self, request_id: str, command: RescheduleCommand) -> CommandResult:
        raise AssertionError("not used by the agent")

    async def assign_vendor(self, request_id: str, command: AssignVendorCommand) -> CommandResult:
        raise AssertionError("not used by the agent")


# --- read model -----------------------------------------------------------------------------------


@dataclass
class FakeReadModel:
    requests: list[tuple[uuid.UUID | None, str | None, RequestSummary]] = field(
        default_factory=list
    )
    prompts: list[tuple[uuid.UUID, OpenPrompt]] = field(default_factory=list)

    async def open_requests(
        self, *, portfolio_id: uuid.UUID, party_id: uuid.UUID | None, unit_ref: str | None
    ) -> Sequence[RequestSummary]:
        return [
            s
            for p, u, s in self.requests
            if (party_id is not None and p == party_id) or (unit_ref is not None and u == unit_ref)
        ]

    async def open_prompts(
        self, *, portfolio_id: uuid.UUID, party_id: uuid.UUID
    ) -> Sequence[OpenPrompt]:
        return [p for owner, p in self.prompts if owner == party_id]


def slot_prompt(request_id: uuid.UUID, *labels: str) -> OpenPrompt:
    return OpenPrompt(
        prompt_id=uuid.uuid5(uuid.NAMESPACE_URL, f"prompt/{request_id}"),
        request_id=request_id,
        kind="slot_selection",
        options=labels,
        expires_at=datetime(2027, 1, 20, tzinfo=UTC),
    )


# --- conversation context -------------------------------------------------------------------------


def facts_for(p: PartyRecord | None, status: ResolutionStatus) -> CallerFacts:
    occ = p.active_occupancies[0] if p is not None and status is ResolutionStatus.RESOLVED else None
    return CallerFacts(
        party_id=p.id if p is not None else None,
        party_kind=PartyKind.TENANT if p is not None else None,
        display_name=p.display_name if p is not None else None,
        resolution=status,
        unit_ref=occ.unit_ref if occ else None,
        property_ref=occ.property_ref if occ else None,
        unit_label=occ.unit_label if occ else None,
        property_label=occ.property_label if occ else None,
    )


def context_for(
    record: ConversationRecord,
    channel: Channel,
    facts: CallerFacts,
    history: Sequence[Message],
    *,
    open_requests: Sequence[RequestSummary] = (),
    summary: str | None = None,
    open_prompts: Sequence[OpenPrompt] = (),
) -> ConversationContext:
    return ConversationContext(
        conversation_id=record.id,
        portfolio_id=record.portfolio_id,
        channel=channel,
        facts=facts,
        summary=summary,
        history=tuple(history),
        open_requests=tuple(open_requests),
        through_seq=record.last_seq,
        open_prompts=tuple(open_prompts),
    )


def in_days(days: int) -> datetime:
    return datetime(2027, 1, 15, tzinfo=UTC) + timedelta(days=days)
