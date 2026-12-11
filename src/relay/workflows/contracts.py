"""Public contract of the maintenance-request workflow.

Everything here crosses a package boundary: the API, the voice/text agent tools and the inbox
router talk to workflows only through ``WorkflowGateway`` with these payload types. Payloads
are plain dataclasses of JSON-compatible fields (str ids, ISO datetimes, lists) because they
are serialized by Temporal's default data converter and must stay replay-compatible:
add fields only with defaults; never rename or remove one.

Signals carry facts from parties (tenant, vendor). Updates carry commands from humans with
authority (operators, approvers, on-call) because they need synchronous validation and a
result; their ``command_id`` is used as the Temporal update id, which deduplicates retries.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol

from relay.domain.enums import ActorKind, IssueCategory, Severity
from relay.domain.refs import Actor

TASK_QUEUE = "relay-maintenance"
WORKFLOW_TYPE = "MaintenanceRequest"
WORKFLOW_ID_PREFIX = "maintenance-request/"


def workflow_id_for(request_id: str) -> str:
    return f"{WORKFLOW_ID_PREFIX}{request_id}"


def request_id_from_workflow_id(workflow_id: str) -> str:
    if not workflow_id.startswith(WORKFLOW_ID_PREFIX):
        raise ValueError(f"not a maintenance-request workflow id: {workflow_id!r}")
    return workflow_id[len(WORKFLOW_ID_PREFIX) :]


# --- shared value types ------------------------------------------------------------------


@dataclass
class ActorRef:
    kind: str
    id: str
    display_name: str = ""
    roles: list[str] = field(default_factory=list)

    @classmethod
    def from_actor(cls, actor: Actor) -> ActorRef:
        return cls(actor.kind.value, actor.id, actor.display_name, list(actor.roles))

    def to_actor(self) -> Actor:
        return Actor(ActorKind(self.kind), self.id, self.display_name, tuple(self.roles))


@dataclass
class TimeWindow:
    start: datetime
    end: datetime


@dataclass
class ContactRoute:
    phone: str | None = None
    email: str | None = None
    preferred: str = "sms"
    """``"sms"`` or ``"email"``: the channel for asynchronous notices to this party."""


# --- start input ---------------------------------------------------------------------------


@dataclass
class IssueReport:
    description: str
    reported_via: str
    """``relay.domain.enums.Channel`` value."""
    reported_at: datetime
    category_hint: str | None = None
    """``IssueCategory`` value suggested by the reporting agent; triage may override."""
    location_detail: str | None = None
    permission_to_enter: bool | None = None
    access_notes: str | None = None
    availability_notes: str | None = None
    source_event_id: str | None = None


@dataclass
class SafetyPrecheck:
    """Result of deterministic safety evaluation already performed by the channel (voice or
    text) when the issue was reported. The workflow re-evaluates and keeps the higher
    severity; ``guidance_delivered_via`` prevents repeating guidance on that channel."""

    severity: str
    category: str
    rule_ids: list[str] = field(default_factory=list)
    guidance_key: str | None = None
    guidance_delivered_via: list[str] = field(default_factory=list)


@dataclass
class MaintenanceRequestInput:
    request_id: str
    portfolio_id: str
    policy_version: int
    tenant_name: str
    contact: ContactRoute
    unit_ref: str
    property_ref: str
    unit_label: str
    property_label: str
    issue: IssueReport
    conversation_id: str | None = None
    tenant_party_id: str | None = None
    tenant_ref: str | None = None
    safety_precheck: SafetyPrecheck | None = None
    carried_state: dict[str, Any] | None = None
    """Opaque state carried across continue-as-new; owned by the workflow implementation."""


# --- signals (facts from parties) ----------------------------------------------------------

SIGNAL_TENANT_MESSAGE = "tenant_message"
SIGNAL_CONTRACTOR_RESPONSE = "contractor_response"
SIGNAL_SLOT_SELECTED = "slot_selected"
SIGNAL_COMPLETION_REPORTED = "completion_reported"
SIGNAL_VERIFICATION_RESPONSE = "verification_response"


@dataclass
class TenantMessage:
    message_id: str
    """Idempotency: the workflow ignores a message id it has already recorded."""
    text: str
    channel: str
    received_at: datetime


@dataclass
class ContractorResponse:
    response_id: str
    offer_id: str
    vendor_ref: str
    accepted: bool
    received_at: datetime
    proposed_windows: list[TimeWindow] = field(default_factory=list)
    quote_cents: int | None = None
    note: str | None = None


@dataclass
class SlotSelection:
    selection_id: str
    prompt_id: str
    option_index: int
    """Zero-based index into the windows offered by that prompt."""
    received_at: datetime


@dataclass
class CompletionReport:
    report_id: str
    by: ActorRef
    completed_at: datetime
    notes: str | None = None


@dataclass
class VerificationResponse:
    response_id: str
    resolved: bool
    received_at: datetime
    note: str | None = None


# --- updates (commands from authorised humans) --------------------------------------------

UPDATE_DECIDE_APPROVAL = "decide_approval"
UPDATE_ACKNOWLEDGE_EMERGENCY = "acknowledge_emergency"
UPDATE_CANCEL = "cancel"
UPDATE_RESCHEDULE = "reschedule"
UPDATE_ASSIGN_VENDOR = "assign_vendor"


@dataclass
class ApprovalDecision:
    command_id: str
    approved: bool
    actor: ActorRef
    reason: str | None = None
    approved_amount_cents: int | None = None
    """Upper bound being approved; must not exceed the actor's policy limit."""


@dataclass
class EmergencyAck:
    command_id: str
    actor: ActorRef
    note: str | None = None


@dataclass
class CancelCommand:
    command_id: str
    actor: ActorRef
    reason: str
    notify_tenant: bool = True


@dataclass
class RescheduleCommand:
    command_id: str
    actor: ActorRef
    reason: str


@dataclass
class AssignVendorCommand:
    command_id: str
    actor: ActorRef
    vendor_ref: str
    window: TimeWindow | None = None
    quote_cents: int | None = None


@dataclass
class CommandResult:
    accepted: bool
    stage: str
    message: str


# --- query -----------------------------------------------------------------------------------

QUERY_SNAPSHOT = "snapshot"


@dataclass
class PendingAction:
    kind: str
    """``approval`` | ``emergency_ack`` | ``vendor_response`` | ``tenant_slot`` |
    ``completion`` | ``verification`` | ``manual_assignment``."""
    since: datetime
    deadline: datetime | None = None
    detail: str = ""


@dataclass
class TimelineEntry:
    entry_id: str
    at: datetime
    kind: str
    actor: ActorRef
    summary: str


@dataclass
class RequestSnapshot:
    request_id: str
    workflow_id: str
    stage: str
    severity: str
    category: str
    title: str
    policy_version: int
    pending: list[PendingAction] = field(default_factory=list)
    timeline: list[TimelineEntry] = field(default_factory=list)
    vendor_ref: str | None = None
    schedule: TimeWindow | None = None
    duplicate_of: str | None = None
    flags: list[str] = field(default_factory=list)


# --- client facade -----------------------------------------------------------------------------


@dataclass
class ReportOutcome:
    request_id: str
    workflow_id: str
    started: bool
    """False when a workflow with this request id already existed (idempotent report)."""


class WorkflowGateway(Protocol):
    """Client-side facade over Temporal used by the API, agent tools and inbox router.

    Raises ``NotFound`` for unknown request ids and ``CapabilityUnavailable`` when Temporal
    is unreachable. A command (Update) the workflow refuses -- its validator rejects it, or
    the request is already closed -- is not an error: it returns
    ``CommandResult(accepted=False, message=...)``, which the operator API reports as a
    conflict.
    """

    async def report_issue(self, request: MaintenanceRequestInput) -> ReportOutcome: ...

    async def tenant_message(self, request_id: str, message: TenantMessage) -> None: ...

    async def contractor_response(self, request_id: str, response: ContractorResponse) -> None: ...

    async def slot_selected(self, request_id: str, selection: SlotSelection) -> None: ...

    async def completion_reported(self, request_id: str, report: CompletionReport) -> None: ...

    async def verification_response(
        self, request_id: str, response: VerificationResponse
    ) -> None: ...

    async def decide_approval(
        self, request_id: str, decision: ApprovalDecision
    ) -> CommandResult: ...

    async def acknowledge_emergency(self, request_id: str, ack: EmergencyAck) -> CommandResult: ...

    async def cancel(self, request_id: str, command: CancelCommand) -> CommandResult: ...

    async def reschedule(self, request_id: str, command: RescheduleCommand) -> CommandResult: ...

    async def assign_vendor(
        self, request_id: str, command: AssignVendorCommand
    ) -> CommandResult: ...

    async def snapshot(self, request_id: str) -> RequestSnapshot: ...


# --- LLM second opinion used by triage ------------------------------------------------------


@dataclass(frozen=True, slots=True)
class IssueClassification:
    category: IssueCategory
    severity: Severity
    rationale: str
    model: str


class IssueClassifier(Protocol):
    async def classify(
        self, description: str, *, category_hint: IssueCategory | None
    ) -> IssueClassification:
        """Raise ``CapabilityUnavailable`` when no dialogue model is configured and
        ``ProviderError`` on provider failure; triage then proceeds on deterministic rules
        alone and records why."""
        ...
