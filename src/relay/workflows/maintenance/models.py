"""Activity names and payloads exchanged between the maintenance workflow and its activities.

Payloads are plain dataclasses with JSON-compatible fields (Temporal's default converter);
they are part of workflow history, so fields are only ever added with defaults. The
workflow refers to activities by name, which keeps the database and PMS client libraries
out of the workflow sandbox and lets tests register recording fakes under the same names.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from relay.workflows.contracts import ActorRef, TimeWindow

ACTIVITY_LOAD_POLICY = "maintenance.load_policy"
ACTIVITY_PROJECT = "maintenance.project"
ACTIVITY_RECORD_DECISION = "maintenance.record_decision"
ACTIVITY_DETECT_DUPLICATE = "maintenance.detect_duplicate"
ACTIVITY_ENQUEUE_MESSAGES = "maintenance.enqueue_messages"
ACTIVITY_ISSUE_PROMPT = "maintenance.issue_prompt"
ACTIVITY_WITHDRAW_PROMPTS = "maintenance.withdraw_prompts"
ACTIVITY_CREATE_VENDOR_OFFER = "maintenance.create_vendor_offer"
ACTIVITY_EXPIRE_OFFER = "maintenance.expire_offer"
ACTIVITY_PMS_CREATE_SERVICE_REQUEST = "maintenance.pms_create_service_request"
ACTIVITY_PMS_CREATE_WORK_ORDER = "maintenance.pms_create_work_order"
ACTIVITY_PMS_UPDATE = "maintenance.pms_update"
ACTIVITY_CLASSIFY_ISSUE = "maintenance.classify_issue"

ALL_ACTIVITY_NAMES = (
    ACTIVITY_LOAD_POLICY,
    ACTIVITY_PROJECT,
    ACTIVITY_RECORD_DECISION,
    ACTIVITY_DETECT_DUPLICATE,
    ACTIVITY_ENQUEUE_MESSAGES,
    ACTIVITY_ISSUE_PROMPT,
    ACTIVITY_WITHDRAW_PROMPTS,
    ACTIVITY_CREATE_VENDOR_OFFER,
    ACTIVITY_EXPIRE_OFFER,
    ACTIVITY_PMS_CREATE_SERVICE_REQUEST,
    ACTIVITY_PMS_CREATE_WORK_ORDER,
    ACTIVITY_PMS_UPDATE,
    ACTIVITY_CLASSIFY_ISSUE,
)


@dataclass
class LoadPolicyInput:
    portfolio_id: str
    version: int


@dataclass
class TimelineRecord:
    entry_id: str
    at: datetime
    kind: str
    actor: ActorRef
    summary: str
    data: dict[str, Any] = field(default_factory=dict)


@dataclass
class Projection:
    """Full projection row for ``maintenance_requests`` plus timeline entries not yet
    written. Upserts are whole-row so a retried or reordered write converges."""

    request_id: str
    portfolio_id: str
    workflow_id: str
    unit_ref: str
    property_ref: str
    category: str
    severity: str
    stage: str
    title: str
    description: str
    policy_version: int
    reported_at: datetime
    as_of: datetime
    """Workflow time of this state; stored as ``updated_at``. A write never replaces a row
    with a later ``updated_at``, so a stale activity attempt that finishes late (after a
    start-to-close timeout and a successful retry) cannot roll the projection back."""
    conversation_id: str | None = None
    tenant_party_id: str | None = None
    duplicate_of: str | None = None
    vendor_ref: str | None = None
    scheduled_start: datetime | None = None
    scheduled_end: datetime | None = None
    pms_service_request_ref: str | None = None
    pms_work_order_ref: str | None = None
    flags: list[str] = field(default_factory=list)
    closed_at: datetime | None = None
    entries: list[TimelineRecord] = field(default_factory=list)


@dataclass
class DecisionRecord:
    request_id: str
    command_id: str
    kind: str
    """``approval`` | ``emergency_ack`` | ``cancellation`` | ``reschedule`` |
    ``vendor_assignment`` | ``completion`` | ``verification``."""
    outcome: str
    actor: ActorRef
    decided_at: datetime
    reason: str | None = None
    amount_cents: int | None = None


@dataclass
class DuplicateCheck:
    projection: Projection
    categories: list[str]
    """Categories considered the same job (same category or same trade)."""


@dataclass
class DuplicateFound:
    request_id: str
    workflow_id: str


@dataclass
class OutboundMessage:
    kind: str
    """Semantic message kind; the idempotency-key namespace (e.g. ``vendor_offer``)."""
    step: str
    """Workflow step that caused the message (e.g. ``sourcing.r1.v0``)."""
    channel: str
    """``sms`` | ``email`` | ``page``."""
    recipient: str
    body: str
    attempt: int = 0
    subject: str | None = None
    urgent: bool = False
    page_contact: str | None = None
    page_severity: str | None = None
    page_dedup_key: str | None = None
    page_action: str | None = None
    """``acknowledge`` or ``resolve`` an earlier page with the same ``page_dedup_key``;
    ``None`` triggers one."""


@dataclass
class MessageBatch:
    portfolio_id: str
    request_id: str
    workflow_id: str
    at: datetime
    """Workflow time at which the messages became necessary (drives quiet-hours deferral)."""
    timezone: str
    quiet_hours: str | None
    messages: list[OutboundMessage]
    conversation_id: str | None = None


@dataclass
class PartyRef:
    kind: str
    """``tenant`` | ``vendor``."""
    display_name: str
    party_id: str | None = None
    external_ref: str | None = None
    phone: str | None = None
    email: str | None = None


@dataclass
class PromptSpec:
    portfolio_id: str
    request_id: str
    workflow_id: str
    step: str
    kind: str
    """``slot_selection`` | ``vendor_offer`` | ``completion_check`` | ``verification``."""
    party: PartyRef
    expires_at: datetime
    code: str | None = None
    options: list[TimeWindow] = field(default_factory=list)
    conversation_id: str | None = None


@dataclass
class WithdrawPrompts:
    request_id: str
    at: datetime
    reason: str
    prompt_ids: list[str] | None = None
    """``None`` withdraws every open prompt of the request."""


@dataclass
class OfferSpec:
    portfolio_id: str
    request_id: str
    vendor_ref: str
    round: int
    offered_at: datetime
    expires_at: datetime


@dataclass
class OfferCreated:
    offer_id: str
    code: str
    vendor: PartyRef
    reachable: bool
    """False when no phone or email is known for the vendor (offer is recorded, not sent)."""


@dataclass
class OfferClose:
    offer_id: str
    status: str
    """``accepted`` | ``declined`` | ``expired`` | ``withdrawn``."""
    at: datetime
    response: dict[str, Any] | None = None


@dataclass
class PmsServiceRequest:
    workflow_id: str
    step: str
    unit_ref: str
    property_ref: str
    title: str
    description: str
    category: str
    severity: str
    tenant_ref: str | None = None
    permission_to_enter: bool | None = None


@dataclass
class PmsWorkOrder:
    workflow_id: str
    step: str
    service_request_ref: str
    vendor_ref: str
    title: str
    description: str
    scheduled_start: datetime | None = None
    not_to_exceed_cents: int | None = None


@dataclass
class PmsUpdate:
    workflow_id: str
    step: str
    target: str
    """``service_request`` | ``work_order``."""
    ref: str
    status: str | None = None
    note: str | None = None
    scheduled_start: datetime | None = None
    vendor_ref: str | None = None


@dataclass
class PmsResult:
    configured: bool
    ref: str | None = None


@dataclass
class ClassifyInput:
    description: str
    category_hint: str | None = None


@dataclass
class ClassifyResult:
    category: str
    severity: str
    rationale: str
    model: str
