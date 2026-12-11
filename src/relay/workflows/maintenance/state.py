"""Durable state of the maintenance workflow.

Lives outside ``workflow.py`` and is imported passed-through the workflow sandbox: the
sandbox proxies the ``datetime`` module, and dataclasses whose type hints resolve to the
proxy cannot be decoded by the payload converter when state is carried across
continue-as-new. Fields are only ever added with defaults (state is part of history).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

from relay.workflows.contracts import (
    ApprovalDecision,
    AssignVendorCommand,
    CancelCommand,
    CommandResult,
    CompletionReport,
    ContractorResponse,
    EmergencyAck,
    RescheduleCommand,
    SlotSelection,
    TenantMessage,
    TimeWindow,
    VerificationResponse,
)
from relay.workflows.maintenance.models import PartyRef, TimelineRecord

DEFAULT_CONTINUE_AS_NEW_AFTER = 2_000


@dataclass
class ChainState:
    """Progress through an escalation chain (on-call pages, approval notifications)."""

    started_at: datetime
    next_step: int = 0
    notified: list[str] = field(default_factory=list)
    last_notified_at: datetime | None = None
    reminders_sent: int = 0


@dataclass
class SlaClock:
    """One SLA target (``acknowledge`` or ``schedule``) of a request.

    ``due`` only ever moves earlier: when severity rises, the clock is re-targeted to "now
    plus the stricter target" if that is sooner. Once breached, ``escalation`` walks the
    policy's SLA escalation chain from the breach instant until the target is met."""

    due: datetime
    met_at: datetime | None = None
    breached_at: datetime | None = None
    escalation: ChainState | None = None


@dataclass
class OfferState:
    offer_id: str
    vendor_ref: str
    code: str
    offered_at: datetime
    deadline: datetime
    windows: list[TimeWindow]
    vendor: PartyRef
    prompt_id: str | None = None


@dataclass
class SlotPromptState:
    prompt_id: str | None
    windows: list[TimeWindow]
    issued_at: datetime
    reminder_at: datetime
    deadline: datetime
    reminded: bool = False
    escalated: bool = False


@dataclass
class VerificationState:
    prompt_id: str | None
    issued_at: datetime
    deadline: datetime
    timed_out: bool = False


@dataclass
class RequestState:
    phase: str
    stage: str
    phase_since: datetime
    severity: str
    category: str
    trade: str
    title: str
    estimate_cents: int = 0
    authorised_cents: int | None = None
    approved_once: bool = False
    approval_round: int = 0
    approval_resume: str = "sourcing"
    approval_amount_cents: int = 0
    flags: list[str] = field(default_factory=list)
    timeline: list[TimelineRecord] = field(default_factory=list)
    unsynced: list[TimelineRecord] = field(default_factory=list)
    entry_seq: int = 0
    dirty: bool = True
    seen_signals: list[str] = field(default_factory=list)
    command_results: dict[str, CommandResult] = field(default_factory=dict)
    guidance_key: str | None = None
    emergency: ChainState | None = None
    emergency_reason: str | None = None
    """What the on-call pages describe when the emergency was raised by a later message."""
    emergency_resume: str | None = None
    """Phase to return to after acknowledgement when the emergency interrupted a lifecycle
    already under way; ``None`` for an emergency found at triage (continues to dedupe)."""
    ack: EmergencyAck | None = None
    approval: ChainState | None = None
    approval_decision: ApprovalDecision | None = None
    duplicate_of: str | None = None
    pms_service_request_ref: str | None = None
    pms_work_order_ref: str | None = None
    round: int = 1
    candidates: list[str] = field(default_factory=list)
    candidate_index: int = 0
    offer: OfferState | None = None
    vendor_ref: str | None = None
    vendor: PartyRef | None = None
    job_code: str | None = None
    proposed_windows: list[TimeWindow] = field(default_factory=list)
    quote_cents: int | None = None
    manual_window: TimeWindow | None = None
    sched_round: int = 0
    slot_prompt: SlotPromptState | None = None
    schedule: TimeWindow | None = None
    reminders_done: list[int] = field(default_factory=list)
    completion_prompted: bool = False
    verification: VerificationState | None = None
    compensations: list[str] = field(default_factory=list)
    cancel: CancelCommand | None = None
    compensated: bool = False
    pending_reschedule: RescheduleCommand | None = None
    pending_assignment: AssignVendorCommand | None = None
    inbox_messages: list[TenantMessage] = field(default_factory=list)
    inbox_responses: list[ContractorResponse] = field(default_factory=list)
    inbox_slots: list[SlotSelection] = field(default_factory=list)
    inbox_completions: list[CompletionReport] = field(default_factory=list)
    inbox_verifications: list[VerificationResponse] = field(default_factory=list)
    closed_at: datetime | None = None
    sla_ack: SlaClock | None = None
    sla_schedule: SlaClock | None = None
    continue_as_new_after: int = DEFAULT_CONTINUE_AS_NEW_AFTER
    runs: int = 1
