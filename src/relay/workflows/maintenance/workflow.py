"""The maintenance-request entity workflow: one execution chain per request.

Structure
---------
All durable state lives in one ``RequestState`` dataclass. The run method is a loop of
re-entrant *steps*: each step looks at the current phase and state, performs at most one
group of activities or one wait, and returns. Every deadline is stored as an absolute
instant in state, so any step can be resumed after continue-as-new simply by running it
again. Between steps the loop handles cross-cutting work (tenant messages, cancellation,
reschedule, manual assignment, SLA escalation) and decides whether to continue as new.
Every wait also wakes for the next SLA deadline, so SLA timers run in any phase.

Facts from parties arrive as signals and are buffered in state (ids deduplicated, also
across continue-as-new). Commands from authorised humans arrive as Updates; validators
check roles, approver limits and stage legality without mutating state; handlers record
the command, persist the decision with actor identity (activity) and return a
``CommandResult``. Temporal deduplicates update ids within a run; ``command_results``
extends that across continue-as-new.

Determinism: time only from ``workflow.now()``; no I/O outside activities; policy is the
pinned version loaded by an activity. Changes to this file after release must be guarded
with ``workflow.patched("<change-id>")`` so histories recorded by older code still replay.
"""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Callable
from datetime import datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, FailureError

with workflow.unsafe.imports_passed_through():
    from relay.domain.enums import IssueCategory, RequestStage, Role, Severity
    from relay.domain.ids import derive_key
    from relay.policy import calendar
    from relay.policy.model import EscalationStep, Policy
    from relay.policy.safety import evaluate_safety, merge_severity
    from relay.workflows.contracts import (
        QUERY_SNAPSHOT,
        SIGNAL_COMPLETION_REPORTED,
        SIGNAL_CONTRACTOR_RESPONSE,
        SIGNAL_SLOT_SELECTED,
        SIGNAL_TENANT_MESSAGE,
        SIGNAL_VERIFICATION_RESPONSE,
        UPDATE_ACKNOWLEDGE_EMERGENCY,
        UPDATE_ASSIGN_VENDOR,
        UPDATE_CANCEL,
        UPDATE_DECIDE_APPROVAL,
        UPDATE_RESCHEDULE,
        WORKFLOW_TYPE,
        ActorRef,
        ApprovalDecision,
        AssignVendorCommand,
        CancelCommand,
        CommandResult,
        CompletionReport,
        ContractorResponse,
        EmergencyAck,
        MaintenanceRequestInput,
        PendingAction,
        RequestSnapshot,
        RescheduleCommand,
        SlotSelection,
        TenantMessage,
        TimelineEntry,
        TimeWindow,
        VerificationResponse,
        workflow_id_for,
    )
    from relay.workflows.maintenance import templates as tpl
    from relay.workflows.maintenance.models import (
        ACTIVITY_CLASSIFY_ISSUE,
        ACTIVITY_CREATE_VENDOR_OFFER,
        ACTIVITY_DETECT_DUPLICATE,
        ACTIVITY_ENQUEUE_MESSAGES,
        ACTIVITY_EXPIRE_OFFER,
        ACTIVITY_ISSUE_PROMPT,
        ACTIVITY_LOAD_POLICY,
        ACTIVITY_PMS_CREATE_SERVICE_REQUEST,
        ACTIVITY_PMS_CREATE_WORK_ORDER,
        ACTIVITY_PMS_UPDATE,
        ACTIVITY_PROJECT,
        ACTIVITY_RECORD_DECISION,
        ACTIVITY_WITHDRAW_PROMPTS,
        ClassifyInput,
        ClassifyResult,
        DecisionRecord,
        DuplicateCheck,
        DuplicateFound,
        LoadPolicyInput,
        MessageBatch,
        OfferClose,
        OfferCreated,
        OfferSpec,
        OutboundMessage,
        PartyRef,
        PmsResult,
        PmsServiceRequest,
        PmsUpdate,
        PmsWorkOrder,
        Projection,
        PromptSpec,
        TimelineRecord,
        WithdrawPrompts,
    )
    from relay.workflows.maintenance.state import (
        ChainState,
        OfferState,
        RequestState,
        SlaClock,
        SlotPromptState,
        VerificationState,
    )

MAX_APPROVAL_REMINDERS = 6
"""Beyond this the request stays in the operator queue; reminders stop being useful."""
MAX_SEEN_SIGNAL_IDS = 2_000
MAX_COMMAND_RESULTS = 500
MAX_TIMELINE_IN_STATE = 300
MIN_TIMER = timedelta(seconds=1)
_PRE_TRIAGE = frozenset({"intake", "triage"})

_NON_RETRYABLE = [
    "InvalidInput",
    "AuthorizationError",
    "PolicyInvalid",
    "NotFound",
    "IdempotencyConflict",
    "ValidationError",
]
_DB_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    non_retryable_error_types=_NON_RETRYABLE,
)
_DB_TIMEOUT = timedelta(seconds=30)
_PMS_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=5),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=5),
    non_retryable_error_types=_NON_RETRYABLE,
)
_PMS_TIMEOUT = timedelta(seconds=60)
_PMS_BUDGET = timedelta(hours=1)
"""How long PMS mirroring may hold up the lifecycle before it proceeds without it."""
_CLASSIFY_RETRY = RetryPolicy(maximum_attempts=2, non_retryable_error_types=_NON_RETRYABLE)
_CLASSIFY_TIMEOUT = timedelta(seconds=20)

SYSTEM_ACTOR = ActorRef("system", "maintenance-workflow", "Relay")

_STAFF_ROLES = {Role.OPERATOR.value, Role.ADMIN.value}
_ACK_ROLES = {Role.ON_CALL.value, Role.OPERATOR.value, Role.ADMIN.value}

_PHASE_STAGE = {
    "intake": RequestStage.INTAKE,
    "triage": RequestStage.TRIAGE,
    "emergency": RequestStage.AWAITING_EMERGENCY_ACK,
    "dedupe": RequestStage.TRIAGE,
    "pms_request": RequestStage.TRIAGE,
    "approval_check": RequestStage.TRIAGE,
    "approval": RequestStage.AWAITING_APPROVAL,
    "sourcing": RequestStage.SOURCING,
    "manual": RequestStage.AWAITING_MANUAL_ASSIGNMENT,
    "work_order": RequestStage.SCHEDULING,
    "scheduling": RequestStage.SCHEDULING,
    "scheduled": RequestStage.SCHEDULED,
    "verification": RequestStage.AWAITING_VERIFICATION,
    "closing": RequestStage.AWAITING_VERIFICATION,
    "closed": RequestStage.CLOSED,
    "cancelled": RequestStage.CANCELLED,
    "rejected": RequestStage.REJECTED,
    "merged": RequestStage.MERGED,
}


_CATEGORY_VALUES = frozenset(c.value for c in IssueCategory)
_SEVERITY_VALUES = frozenset(s.value for s in Severity)


def _reject(message: str) -> ApplicationError:
    return ApplicationError(message, type="CommandRejected", non_retryable=True)


def _format_duration(delta: timedelta) -> str:
    minutes = max(int(delta.total_seconds() // 60), 0)
    hours, minutes = divmod(minutes, 60)
    days, hours = divmod(hours, 24)
    parts = [f"{days}d" if days else "", f"{hours}h" if hours else ""]
    parts.append(f"{minutes}m" if minutes or not (days or hours) else "")
    return " ".join(p for p in parts if p)


def encode_state(state: RequestState) -> dict[str, Any]:
    """Carried state goes through the workflow's own payload converter both ways, so it
    round-trips exactly like workflow inputs do (datetimes, nested dataclasses)."""
    payload = workflow.payload_converter().to_payload(state)
    data: dict[str, Any] = json.loads(payload.data)
    return {"state": data}


def decode_state(carried: dict[str, Any]) -> RequestState | None:
    raw = carried.get("state")
    if raw is None:
        return None
    converter = workflow.payload_converter()
    state: RequestState = converter.from_payload(converter.to_payload(raw), RequestState)
    return state


# --- workflow ---------------------------------------------------------------------------------


@workflow.defn(name=WORKFLOW_TYPE)
class MaintenanceRequestWorkflow:
    @workflow.init
    def __init__(self, inp: MaintenanceRequestInput) -> None:
        self._inp = inp
        self._policy: Policy | None = None
        carried = inp.carried_state or {}
        restored = decode_state(carried)
        if restored is not None:
            restored.runs += 1
            self.s = restored
            self._fresh = False
        else:
            self.s = RequestState(
                phase="intake",
                stage=RequestStage.INTAKE.value,
                phase_since=workflow.now(),
                severity=Severity.ROUTINE.value,
                category=inp.issue.category_hint or IssueCategory.OTHER.value,
                trade="",
                title=tpl.summarize(inp.issue.description, 80),
            )
            settings = carried.get("settings") or {}
            threshold = settings.get("continue_as_new_after")
            if isinstance(threshold, int) and threshold > 0:
                self.s.continue_as_new_after = threshold
            self._fresh = True

    # ---- run loop ----------------------------------------------------------------------

    @workflow.run
    async def run(self, inp: MaintenanceRequestInput) -> str:
        policy_doc = await self._act(
            ACTIVITY_LOAD_POLICY, LoadPolicyInput(inp.portfolio_id, inp.policy_version), dict
        )
        self._policy = Policy.model_validate(policy_doc)
        if self._fresh:
            self._note("reported", f"Reported via {inp.issue.reported_via}: {self.s.title}")
            self._enter("triage")
            await self._sync()
        while True:
            await self._handle_tenant_messages()
            if self.s.cancel is not None and not self._terminal():
                await self._cancel()
            if self._terminal():
                break
            await self._handle_commands()
            await self._escalate_sla()
            if self._should_continue_as_new():
                if await self._ready_to_continue_as_new():
                    workflow.continue_as_new(
                        dataclasses.replace(inp, carried_state=encode_state(self.s))
                    )
                continue
            await self._step()
            await self._sync()
        if workflow.patched("close-pages-on-end"):
            await self._send(self._page_closures("resolve"))
        await self._sync()
        await workflow.wait_condition(workflow.all_handlers_finished)
        return self.s.stage

    async def _step(self) -> None:
        steps: dict[str, Callable[[], Any]] = {
            "triage": self._triage,
            "emergency": self._emergency,
            "dedupe": self._dedupe,
            "pms_request": self._pms_request,
            "approval_check": self._approval_check,
            "approval": self._approval,
            "sourcing": self._sourcing,
            "manual": self._manual,
            "work_order": self._work_order,
            "scheduling": self._scheduling,
            "scheduled": self._scheduled,
            "verification": self._verification,
            "closing": self._closing,
        }
        await steps[self.s.phase]()

    def _should_continue_as_new(self) -> bool:
        info = workflow.info()
        return (
            info.get_current_history_length() >= self.s.continue_as_new_after
            or info.is_continue_as_new_suggested()
        )

    async def _ready_to_continue_as_new(self) -> bool:
        """Continue-as-new must not cut off an in-flight Update handler, so it waits for them.
        Not unconditionally, though: the cancel handler itself waits for the run loop to reach
        a terminal stage, so a cancel accepted while we wait would deadlock both sides. Any
        command or tenant message that arrives sends control back to the loop, which applies
        it; continue-as-new is attempted again on the next iteration. The check is repeated
        after the projection sync because a handler can be admitted while that activity runs.
        """

        def settled() -> bool:
            return workflow.all_handlers_finished() and not self._interrupted()

        await workflow.wait_condition(lambda: settled() or self._interrupted())
        if not settled():
            return False
        await self._sync()
        return settled()

    # ---- small helpers -------------------------------------------------------------------

    @property
    def policy(self) -> Policy:
        if self._policy is None:  # pragma: no cover - set before any step runs
            raise RuntimeError("policy not loaded")
        return self._policy

    def _terminal(self) -> bool:
        return RequestStage(self.s.stage).is_terminal

    def _enter(self, phase: str) -> None:
        self.s.phase = phase
        self.s.phase_since = workflow.now()
        stage = _PHASE_STAGE[phase].value
        if stage != self.s.stage:
            self.s.stage = stage
        self.s.dirty = True

    def _flag(self, flag: str) -> None:
        if flag not in self.s.flags:
            self.s.flags.append(flag)
            self.s.dirty = True

    def _note(
        self,
        kind: str,
        summary: str,
        actor: ActorRef | None = None,
        data: dict[str, Any] | None = None,
    ) -> None:
        self.s.entry_seq += 1
        entry = TimelineRecord(
            entry_id=f"{self.s.entry_seq:05d}.{kind}",
            at=workflow.now(),
            kind=kind,
            actor=actor or SYSTEM_ACTOR,
            summary=summary,
            data=data or {},
        )
        self.s.timeline.append(entry)
        del self.s.timeline[:-MAX_TIMELINE_IN_STATE]
        self.s.unsynced.append(entry)
        self.s.dirty = True

    @property
    def _wf_id(self) -> str:
        return workflow_id_for(self._inp.request_id)

    @property
    def _ref(self) -> str:
        return self._inp.request_id[-6:].upper()

    @property
    def _tz(self) -> ZoneInfo:
        return self.policy.timezone_for(self._inp.property_ref)

    @property
    def _location(self) -> str:
        return f"{self._inp.property_label}, {self._inp.unit_label}"

    def _is_emergency(self) -> bool:
        return Severity(self.s.severity) is Severity.EMERGENCY

    def _interrupted(self) -> bool:
        s = self.s
        return bool(
            s.cancel is not None
            or s.pending_reschedule is not None
            or s.pending_assignment is not None
            or s.inbox_messages
        )

    async def _wait(self, ready: Callable[[], bool], deadline: datetime | None) -> None:
        """Wait until ``ready``, an interrupt, or ``deadline``; the caller re-examines state."""

        def done() -> bool:
            return ready() or self._interrupted()

        if done():
            return
        sla_due = self._sla_next_due()
        if sla_due is not None and (deadline is None or sla_due < deadline):
            deadline = sla_due
        if deadline is None:
            await workflow.wait_condition(done)
            return
        remaining = deadline - workflow.now()
        if remaining <= timedelta(0):
            return
        try:
            await workflow.wait_condition(done, timeout=max(remaining, MIN_TIMER))
        except TimeoutError:
            return

    async def _act(
        self,
        name: str,
        arg: Any,
        result_type: type | None = None,
        *,
        start_to_close: timedelta = _DB_TIMEOUT,
        retry: RetryPolicy = _DB_RETRY,
        schedule_to_close: timedelta | None = None,
    ) -> Any:
        return await workflow.execute_activity(
            name,
            arg,
            result_type=result_type,
            start_to_close_timeout=start_to_close,
            schedule_to_close_timeout=schedule_to_close,
            retry_policy=retry,
        )

    async def _sync(self) -> None:
        if not self.s.dirty and not self.s.unsynced:
            return
        await self._act(ACTIVITY_PROJECT, self._projection(with_entries=True))
        self.s.unsynced = []
        self.s.dirty = False

    def _projection(self, *, with_entries: bool) -> Projection:
        i, s = self._inp, self.s
        return Projection(
            request_id=i.request_id,
            portfolio_id=i.portfolio_id,
            workflow_id=self._wf_id,
            unit_ref=i.unit_ref,
            property_ref=i.property_ref,
            category=s.category,
            severity=s.severity,
            stage=s.stage,
            title=s.title,
            description=i.issue.description,
            policy_version=i.policy_version,
            reported_at=i.issue.reported_at,
            as_of=workflow.now(),
            conversation_id=i.conversation_id,
            tenant_party_id=i.tenant_party_id,
            duplicate_of=s.duplicate_of,
            vendor_ref=s.vendor_ref,
            scheduled_start=s.schedule.start if s.schedule else None,
            scheduled_end=s.schedule.end if s.schedule else None,
            pms_service_request_ref=s.pms_service_request_ref,
            pms_work_order_ref=s.pms_work_order_ref,
            flags=list(s.flags),
            closed_at=s.closed_at,
            entries=list(s.unsynced) if with_entries else [],
        )

    async def _send(self, messages: list[OutboundMessage]) -> None:
        if not messages:
            return
        quiet = self.policy.conversation.quiet_hours
        quiet_text = None
        if quiet is not None:
            end = "24:00" if quiet.end == time.max else f"{quiet.end:%H:%M}"
            quiet_text = f"{quiet.start:%H:%M}-{end}"
        await self._act(
            ACTIVITY_ENQUEUE_MESSAGES,
            MessageBatch(
                portfolio_id=self._inp.portfolio_id,
                request_id=self._inp.request_id,
                workflow_id=self._wf_id,
                at=workflow.now(),
                timezone=self.policy.timezone_for(self._inp.property_ref).key,
                quiet_hours=quiet_text,
                messages=messages,
                conversation_id=self._inp.conversation_id,
            ),
            int,
        )

    def _tenant_message(
        self, kind: str, step: str, body: str, *, urgent: bool = False
    ) -> list[OutboundMessage]:
        c = self._inp.contact
        if c.preferred == "email" and c.email:
            subject = f"{self.policy.conversation.organization_name}: maintenance request"
            return [
                OutboundMessage(kind, step, "email", c.email, body, subject=subject, urgent=urgent)
            ]
        if c.phone:
            return [OutboundMessage(kind, step, "sms", c.phone, body, urgent=urgent)]
        if c.email:
            subject = f"{self.policy.conversation.organization_name}: maintenance request"
            return [
                OutboundMessage(kind, step, "email", c.email, body, subject=subject, urgent=urgent)
            ]
        self._flag("tenant_unreachable")
        return []

    def _vendor_message(
        self, vendor: PartyRef, kind: str, step: str, body: str, *, urgent: bool = False
    ) -> list[OutboundMessage]:
        if vendor.phone:
            return [OutboundMessage(kind, step, "sms", vendor.phone, body, urgent=urgent)]
        if vendor.email:
            subject = f"{self.policy.conversation.organization_name}: job update"
            return [
                OutboundMessage(
                    kind, step, "email", vendor.email, body, subject=subject, urgent=urgent
                )
            ]
        return []

    def _staff_messages(
        self,
        contact_name: str,
        *,
        kind: str,
        step: str,
        body: str,
        urgent: bool,
        page: bool = False,
        page_key: str | None = None,
    ) -> list[OutboundMessage]:
        """``page_key`` distinguishes incidents that share a message kind (the pager
        deduplicates on it); it defaults to the kind, one incident per kind and contact."""
        contact = self.policy.contacts[contact_name]
        out: list[OutboundMessage] = []
        if page and contact.pager:
            out.append(
                OutboundMessage(
                    kind,
                    step,
                    "page",
                    contact_name,
                    body,
                    urgent=True,
                    page_contact=contact_name,
                    page_severity=self.s.severity,
                    page_dedup_key=self._page_key(page_key or kind, contact_name),
                )
            )
        if contact.sms:
            out.append(OutboundMessage(kind, step, "sms", contact.sms, body, urgent=urgent))
        elif contact.email:
            subject = f"Request {self._ref}: {kind.replace('_', ' ')}"
            out.append(
                OutboundMessage(
                    kind, step, "email", contact.email, body, subject=subject, urgent=urgent
                )
            )
        return out

    def _page_key(self, incident: str, contact_name: str) -> str:
        return derive_key("page", self._inp.request_id, incident, contact_name)

    def _page_closures(self, action: str) -> list[OutboundMessage]:
        """``acknowledge`` / ``resolve`` every emergency page sent for this request, so the
        paging system stops escalating on its own once a human owns the emergency, and the
        incident closes with the request. Only pager contacts were paged; the keys are the
        ones their triggers used."""
        chain = self.s.emergency
        if chain is None:
            return []
        done = "acknowledged" if action == "acknowledge" else "resolved"
        out: list[OutboundMessage] = []
        for contact in dict.fromkeys(chain.notified):
            spec = self.policy.contacts.get(contact)
            if spec is None or not spec.pager:
                continue
            out.append(
                OutboundMessage(
                    f"emergency_page_{action}",
                    f"emergency.{action}",
                    "page",
                    contact,
                    f"Request {self._ref}: emergency {done}",
                    urgent=True,
                    page_contact=contact,
                    page_severity=self.s.severity,
                    page_dedup_key=self._page_key("emergency_page", contact),
                    page_action=action,
                )
            )
        return out

    async def _notify_operator(self, reason: str, step: str) -> None:
        chain = self.policy.sla.escalation_chain
        body = tpl.operator_attention(self.policy.conversation, self._ref, reason)
        await self._send(
            self._staff_messages(
                chain[0].contact, kind="operator_attention", step=step, body=body, urgent=True
            )
        )

    def _tenant_party(self) -> PartyRef:
        i = self._inp
        return PartyRef(
            kind="tenant",
            display_name=i.tenant_name,
            party_id=i.tenant_party_id,
            external_ref=i.tenant_ref,
            phone=i.contact.phone,
            email=i.contact.email,
        )

    async def _issue_prompt(
        self,
        step: str,
        kind: str,
        party: PartyRef,
        expires_at: datetime,
        *,
        code: str | None = None,
        options: list[TimeWindow] | None = None,
    ) -> str | None:
        prompt_id: str | None = await self._act(
            ACTIVITY_ISSUE_PROMPT,
            PromptSpec(
                portfolio_id=self._inp.portfolio_id,
                request_id=self._inp.request_id,
                workflow_id=self._wf_id,
                step=step,
                kind=kind,
                party=party,
                expires_at=expires_at,
                code=code,
                options=options or [],
                conversation_id=self._inp.conversation_id if party.kind == "tenant" else None,
            ),
            str,
        )
        if prompt_id is None:
            self._flag("prompt_unroutable")
        return prompt_id

    async def _withdraw_prompts(self, reason: str, prompt_ids: list[str] | None = None) -> None:
        if prompt_ids is not None and not prompt_ids:
            return
        await self._act(
            ACTIVITY_WITHDRAW_PROMPTS,
            WithdrawPrompts(self._inp.request_id, workflow.now(), reason, prompt_ids),
            int,
        )

    async def _pms(self, name: str, arg: Any) -> PmsResult | None:
        """PMS mirroring is not on the critical path of the repair: after ``_PMS_BUDGET`` of
        retries the lifecycle continues and the request is flagged for operators."""
        try:
            result: PmsResult = await self._act(
                name,
                arg,
                PmsResult,
                start_to_close=_PMS_TIMEOUT,
                retry=_PMS_RETRY,
                schedule_to_close=_PMS_BUDGET,
            )
        except ActivityError as exc:
            self._flag("pms_sync_failed")
            self._note("pms_failed", f"PMS update failed ({name.rsplit('.', 1)[-1]}): {exc.cause}")
            return None
        if not result.configured:
            self._flag("pms_not_configured")
        return result

    async def _record_decision(
        self,
        *,
        command_id: str,
        kind: str,
        outcome: str,
        actor: ActorRef,
        reason: str | None = None,
        amount_cents: int | None = None,
    ) -> None:
        await self._act(
            ACTIVITY_RECORD_DECISION,
            DecisionRecord(
                request_id=self._inp.request_id,
                command_id=command_id,
                kind=kind,
                outcome=outcome,
                actor=actor,
                decided_at=workflow.now(),
                reason=reason,
                amount_cents=amount_cents,
            ),
        )

    def _chain_due(self, chain: list[EscalationStep], state: ChainState, index: int) -> datetime:
        offset = sum((step.after for step in chain[: index + 1]), timedelta(0))
        return state.started_at + offset

    def _authorised_limit(self) -> int:
        if self.s.authorised_cents is not None:
            return self.s.authorised_cents
        return self.policy.approval.nte_for(self._inp.property_ref)

    # ---- SLA clocks ------------------------------------------------------------------------
    #
    # Two targets per request, from ``policy.sla`` by current severity:
    #   acknowledge -- an accountable human has taken ownership: the on-call acknowledgement
    #                  of an emergency, a vendor accepting the job, or an operator assigning
    #                  one. The automatic "request received" text does not count.
    #   schedule    -- a visit window is confirmed (stage SCHEDULED).
    # Targets are elapsed (wall-clock) time from the tenant's report: they are commitments
    # to the tenant, and the policy states them as durations ("1d", "3d") that would mean
    # weeks if only business hours counted. A missed target walks ``sla.escalation_chain``
    # (each step ``after`` the previous) until the target is met or the request ends.

    def _sla_clocks(self) -> list[tuple[str, SlaClock]]:
        pairs = (("acknowledge", self.s.sla_ack), ("schedule", self.s.sla_schedule))
        return [(name, clock) for name, clock in pairs if clock is not None]

    def _sla_target(self, name: str, severity: Severity) -> timedelta:
        targets = self.policy.sla.for_severity(severity)
        return targets.acknowledge_within if name == "acknowledge" else targets.schedule_within

    def _start_sla(self) -> None:
        """Clocks run from the tenant's report, not from workflow start, so a request that
        reached the workflow late has already used part of its target. A report stamped in
        the future (channel clock skew) counts from now."""
        s = self.s
        now = workflow.now()
        reported = self._inp.issue.reported_at
        if reported.tzinfo is None:
            reported = reported.replace(tzinfo=now.tzinfo)
        start = min(reported, now)
        severity = Severity(s.severity)
        if s.sla_ack is None:
            s.sla_ack = SlaClock(start + self._sla_target("acknowledge", severity))
            if s.ack is not None:
                s.sla_ack.met_at = now
        if s.sla_schedule is None:
            s.sla_schedule = SlaClock(start + self._sla_target("schedule", severity))
        s.dirty = True

    def _retarget_sla(self) -> None:
        """Severity rose: each open target becomes due at the sooner of its current due time
        and now plus the stricter target."""
        now, severity = workflow.now(), Severity(self.s.severity)
        for name, clock in self._sla_clocks():
            if clock.met_at is None:
                clock.due = min(clock.due, now + self._sla_target(name, severity))

    def _sla_met(self, name: str) -> None:
        clock = self.s.sla_ack if name == "acknowledge" else self.s.sla_schedule
        if clock is None or clock.met_at is not None:
            return
        clock.met_at = workflow.now()
        if clock.breached_at is not None:
            late = clock.met_at - clock.due
            self._note(
                "sla_met_late",
                f"SLA target '{name}' met {_format_duration(late)} after it was due",
                data={"target": name, "due": clock.due.isoformat()},
            )

    def _sla_next_due(self) -> datetime | None:
        if self._policy is None or self._terminal() or self.s.phase in _PRE_TRIAGE:
            return None
        chain = self.policy.sla.escalation_chain
        dues: list[datetime] = []
        for _name, clock in self._sla_clocks():
            if clock.met_at is not None:
                continue
            esc = clock.escalation
            if esc is None:
                dues.append(clock.due)
            elif esc.next_step < len(chain):
                dues.append(self._chain_due(chain, esc, esc.next_step))
        return min(dues, default=None)

    async def _escalate_sla(self) -> None:
        """Record breaches and send every escalation step that is due. Re-entrant: each step
        is sent once (``next_step``), and message keys derive from the step name."""
        s = self.s
        if self._terminal() or s.phase in _PRE_TRIAGE:
            return
        now = workflow.now()
        chain = self.policy.sla.escalation_chain
        severity = Severity(s.severity)
        out: list[OutboundMessage] = []
        for name, clock in self._sla_clocks():
            if clock.met_at is not None:
                continue
            if clock.escalation is None:
                if now < clock.due:
                    continue
                clock.breached_at = now
                clock.escalation = ChainState(started_at=now)
                self._flag(f"sla_{name}_breached")
                self._note(
                    "sla_breached",
                    f"SLA target '{name}' missed ({severity.value}; was due "
                    f"{tpl.format_instant(clock.due, self._tz)})",
                    data={"target": name, "due": clock.due.isoformat()},
                )
            esc = clock.escalation
            while esc.next_step < len(chain) and self._chain_due(chain, esc, esc.next_step) <= now:
                contact = chain[esc.next_step].contact
                step = f"sla.{name}.r{s.round}.{esc.next_step}"
                body = tpl.sla_escalation(
                    self.policy.conversation,
                    self._ref,
                    target=name,
                    severity=severity.value,
                    due=clock.due,
                    stage=s.stage,
                    tz=self._tz,
                )
                out += self._staff_messages(
                    contact,
                    kind="sla_escalation",
                    step=step,
                    body=body,
                    urgent=severity >= Severity.URGENT,
                    page=severity is Severity.EMERGENCY,
                    page_key=step,
                )
                esc.notified.append(contact)
                esc.last_notified_at = now
                self._note(
                    "sla_escalated",
                    f"SLA '{name}' escalated to {contact} (step {esc.next_step + 1})",
                    data={"target": name, "contact": contact},
                )
                esc.next_step += 1
        await self._send(out)

    # ---- cross-cutting handling between steps ---------------------------------------------

    async def _handle_tenant_messages(self) -> None:
        """Tenant follow-ups (including reports merged from duplicate requests) are recorded
        and re-run through deterministic safety rules: a message can raise severity. A raise
        to emergency gets the same guarantees as an emergency found at triage: guidance to
        the tenant at once, then the on-call chain escalating step by step until a human
        acknowledges (see ``_raise_emergency``)."""
        while self.s.inbox_messages:
            msg = self.s.inbox_messages.pop(0)
            tenant = ActorRef("tenant", self._inp.tenant_ref or "tenant", self._inp.tenant_name)
            self._note(
                "tenant_message", tpl.summarize(msg.text), tenant, {"message_id": msg.message_id}
            )
            if self._terminal():
                continue
            local_date = msg.received_at.astimezone(self._tz).date()
            assessment = evaluate_safety(msg.text, self.policy.safety, local_date=local_date)
            if assessment.severity is None or assessment.severity <= Severity(self.s.severity):
                if (
                    assessment.is_emergency
                    and self.s.ack is not None
                    and self.s.phase != "emergency"
                    and workflow.patched("emergency-follow-up-notice")
                ):
                    await self._emergency_follow_up(msg)
                continue
            self.s.severity = assessment.severity.value
            self._flag("severity_raised_by_message")
            self._note("severity_raised", f"Severity raised to {self.s.severity} by tenant message")
            self._retarget_sla()
            if assessment.severity is Severity.EMERGENCY:
                guidance = assessment.guidance_key and self.policy.safety.guidance.get(
                    assessment.guidance_key
                )
                if guidance:
                    step = f"message.{msg.message_id}"
                    await self._send(
                        self._tenant_message("emergency_guidance", step, guidance.sms, urgent=True)
                    )
                self._raise_emergency(tpl.summarize(msg.text))

    async def _emergency_follow_up(self, msg: TenantMessage) -> None:
        """An emergency message about an emergency someone already acknowledged ("the smell
        is stronger", the details the assistant collected after the safety path paged). The
        chain is not restarted -- a human owns the incident -- but that human is told at
        once: the contact paged last before the acknowledgement (the one who answered, or
        the nearest to it), else the first escalation contact."""
        notified = self.s.emergency.notified if self.s.emergency is not None else []
        contact = notified[-1] if notified else self.policy.sla.escalation_chain[0].contact
        summary = tpl.summarize(msg.text)
        await self._send(
            self._staff_messages(
                contact,
                kind="emergency_follow_up",
                step=f"message.{msg.message_id}",
                body=tpl.emergency_follow_up(self.policy.conversation, self._ref, summary),
                urgent=True,
            )
        )
        self._note("emergency_follow_up", f"Told {contact} about a further emergency message")

    def _raise_emergency(self, reason: str) -> None:
        """Interrupt the lifecycle for an emergency reported after triage. The emergency
        step pages the on-call chain (step 0 immediately) and waits for acknowledgement,
        which authorises the emergency spend; the interrupted phase then resumes. A pending
        approval resumes at the check, because the acknowledgement may already cover the
        amount; one decided in the same activation resumes where it is applied."""
        s = self.s
        if s.phase == "emergency":
            return
        now = workflow.now()
        s.emergency = ChainState(started_at=now)
        s.emergency_reason = reason
        pending_approval = s.phase == "approval" and s.approval_decision is None
        s.emergency_resume = "approval_check" if pending_approval else s.phase
        if s.sla_ack is not None and s.sla_ack.met_at is not None:
            # A vendor owning a routine job is not an on-call human owning an emergency.
            s.sla_ack = SlaClock(now + self._sla_target("acknowledge", Severity.EMERGENCY))
        self._note("emergency_raised", f"Emergency reported by the tenant: {reason}")
        self._enter("emergency")

    async def _handle_commands(self) -> None:
        s = self.s
        if s.pending_reschedule is not None:
            cmd = s.pending_reschedule
            s.pending_reschedule = None
            if s.phase in ("scheduling", "scheduled"):
                await self._reschedule(cmd)
            else:
                self._note(
                    "command_superseded", "Reschedule not applied: the request moved on", cmd.actor
                )
        if s.pending_assignment is not None:
            assign = s.pending_assignment
            s.pending_assignment = None
            if s.phase in ("sourcing", "manual"):
                await self._apply_assignment(assign)
            else:
                self._note(
                    "command_superseded",
                    "Vendor assignment not applied: the request moved on",
                    assign.actor,
                )

    # ---- triage ----------------------------------------------------------------------------

    async def _triage(self) -> None:
        inp, policy = self._inp, self.policy
        local_date = workflow.now().astimezone(self._tz).date()
        assessment = evaluate_safety(inp.issue.description, policy.safety, local_date=local_date)
        category = assessment.category
        severity = assessment.severity
        guidance = assessment.guidance_key
        rules = [m.rule_id for m in assessment.matches]
        s = self.s
        pre = inp.safety_precheck
        if pre is not None:
            pre_sev = Severity(pre.severity)
            if severity is None or pre_sev > severity:
                category, severity, guidance = (
                    IssueCategory(pre.category),
                    pre_sev,
                    pre.guidance_key,
                )
                rules = list(pre.rule_ids)
        deterministic_category = category is not None
        if category is None:
            hint = inp.issue.category_hint
            category = IssueCategory(hint) if hint in _CATEGORY_VALUES else None
        category = category or IssueCategory.OTHER
        # A tenant message processed before this step may already have raised severity.
        severity = Severity.max(
            policy.triage.categories[category].default_severity, severity, Severity(s.severity)
        )

        if policy.triage.llm_second_opinion:
            opinion = await self._classify()
            if opinion is None:
                self._flag("classifier_unavailable")
                self._note(
                    "classifier",
                    "Second-opinion classifier unavailable; deterministic triage stands",
                )
            else:
                if not deterministic_category and inp.issue.category_hint is None:
                    category = IssueCategory(opinion.category)
                    severity = Severity.max(
                        severity, policy.triage.categories[category].default_severity
                    )
                raised = merge_severity(severity, Severity(opinion.severity))
                if raised > severity:
                    self._flag("severity_raised_by_classifier")
                severity = raised
                self._note(
                    "classifier",
                    f"Classifier ({opinion.model}) opinion: {opinion.category}/{opinion.severity}",
                    data={"rationale": tpl.summarize(opinion.rationale, 300)},
                )

        cat_policy = policy.triage.categories[category]
        s.category, s.severity, s.trade = category.value, severity.value, cat_policy.trade
        s.estimate_cents = cat_policy.estimated_cost_cents
        s.guidance_key = guidance
        label = category.value.replace("_", " ").capitalize()
        s.title = f"{label}: {tpl.summarize(inp.issue.description, 60)}"
        self._note(
            "triaged",
            f"Triaged as {severity.value} {category.value} (trade {cat_policy.trade})",
            data={"rules": rules},
        )
        self._start_sla()
        if severity is Severity.EMERGENCY and s.emergency is not None:
            # Raised by a message before triage ran; already paged and acknowledged.
            self._enter("dedupe")
        elif severity is Severity.EMERGENCY:
            s.emergency = ChainState(started_at=workflow.now())
            out: list[OutboundMessage] = []
            delivered = set(pre.guidance_delivered_via) if pre else set()
            g = policy.safety.guidance.get(guidance) if guidance else None
            if g is not None and "sms" not in delivered:
                out += self._tenant_message("emergency_guidance", "triage", g.sms, urgent=True)
            await self._send(out)
            self._enter("emergency")
        else:
            body = tpl.tenant_received(policy.conversation, self._ref, s.severity)
            await self._send(
                self._tenant_message(
                    "request_received", "triage", body, urgent=severity >= Severity.URGENT
                )
            )
            self._enter("dedupe")

    async def _classify(self) -> ClassifyResult | None:
        try:
            result: ClassifyResult | None = await self._act(
                ACTIVITY_CLASSIFY_ISSUE,
                ClassifyInput(self._inp.issue.description, self._inp.issue.category_hint),
                ClassifyResult,
                start_to_close=_CLASSIFY_TIMEOUT,
                retry=_CLASSIFY_RETRY,
            )
        except ActivityError:
            return None
        if result is None:
            return None
        if result.category not in _CATEGORY_VALUES or result.severity not in _SEVERITY_VALUES:
            return None
        return result

    # ---- emergency ------------------------------------------------------------------------

    async def _emergency(self) -> None:
        s, policy = self.s, self.policy
        chain_state = s.emergency
        assert chain_state is not None
        if s.ack is not None:
            # The acknowledgement authorises the emergency spend; it never lowers an amount
            # that was already authorised (property limit or an earlier approval).
            s.authorised_cents = max(policy.safety.emergency_nte_cents, self._authorised_limit())
            self._note(
                "emergency_acknowledged",
                f"Emergency acknowledged by {s.ack.actor.display_name or s.ack.actor.id}",
                s.ack.actor,
            )
            self._sla_met("acknowledge")
            if workflow.patched("close-pages-on-ack"):
                await self._send(self._page_closures("acknowledge"))
            resume = s.emergency_resume or "dedupe"
            s.emergency_resume = None
            if resume == "sourcing" and s.offer is not None:
                # The open offer was sent with a routine (business-hours) deadline.
                s.offer.deadline = min(
                    s.offer.deadline, workflow.now() + policy.vendors.emergency_offer_timeout
                )
            self._enter(resume)
            return
        chain = policy.safety.on_call_chain
        out: list[OutboundMessage] = []
        while (
            chain_state.next_step < len(chain)
            and self._chain_due(chain, chain_state, chain_state.next_step) <= workflow.now()
        ):
            step = chain[chain_state.next_step]
            body = tpl.page_emergency(
                s.emergency_reason or tpl.summarize(self._inp.issue.description),
                self._location,
                s.category,
                self._ref,
            )
            out += self._staff_messages(
                step.contact,
                kind="emergency_page",
                step=f"emergency.{chain_state.next_step}",
                body=body,
                urgent=True,
                page=True,
            )
            chain_state.notified.append(step.contact)
            chain_state.last_notified_at = workflow.now()
            self._note("paged", f"Paged {step.contact} (step {chain_state.next_step + 1})")
            chain_state.next_step += 1
        await self._send(out)
        if chain_state.next_step >= len(chain):
            if "emergency_chain_exhausted" not in s.flags:
                self._flag("emergency_chain_exhausted")
                self._note(
                    "escalation_exhausted", "On-call chain exhausted without acknowledgement"
                )
            next_due = None
        else:
            next_due = self._chain_due(chain, chain_state, chain_state.next_step)
        await self._sync()
        await self._wait(lambda: s.ack is not None, next_due)

    # ---- duplicates and PMS service request -----------------------------------------------

    async def _dedupe(self) -> None:
        s, policy = self.s, self.policy
        same_job = [
            c.value
            for c, cp in policy.triage.categories.items()
            if c.value == s.category or cp.trade == s.trade
        ]
        found: DuplicateFound | None = await self._act(
            ACTIVITY_DETECT_DUPLICATE,
            DuplicateCheck(self._projection(with_entries=False), same_job),
            DuplicateFound,
        )
        if found is None:
            self._enter("pms_request")
            return
        merged = TenantMessage(
            message_id=f"merged:{self._inp.request_id}",
            text=self._inp.issue.description,
            channel=self._inp.issue.reported_via,
            received_at=self._inp.issue.reported_at,
        )
        try:
            await workflow.get_external_workflow_handle(found.workflow_id).signal(
                SIGNAL_TENANT_MESSAGE, merged
            )
        except FailureError:
            # The other request closed between detection and the signal; handle ours.
            self._note(
                "duplicate_closed", f"Matching request {found.request_id} closed; continuing"
            )
            self._enter("pms_request")
            return
        s.duplicate_of = found.request_id
        self._note("merged", f"Merged into open request {found.request_id}")
        await self._send(
            self._tenant_message("merged", "dedupe", tpl.tenant_merged(policy.conversation))
        )
        s.closed_at = workflow.now()
        self._enter("merged")

    async def _pms_request(self) -> None:
        i, s = self._inp, self.s
        result = await self._pms(
            ACTIVITY_PMS_CREATE_SERVICE_REQUEST,
            PmsServiceRequest(
                workflow_id=self._wf_id,
                step="service_request",
                unit_ref=i.unit_ref,
                property_ref=i.property_ref,
                title=s.title,
                description=i.issue.description,
                category=s.category,
                severity=s.severity,
                tenant_ref=i.tenant_ref,
                permission_to_enter=i.issue.permission_to_enter,
            ),
        )
        if result is not None and result.ref is not None:
            s.pms_service_request_ref = result.ref
            s.compensations.append("pms_service_request")
            self._note("pms_service_request", f"PMS service request {result.ref}")
        s.approval_resume = "sourcing"
        self._enter("approval_check")

    # ---- approval --------------------------------------------------------------------------

    async def _approval_check(self) -> None:
        s, policy = self.s, self.policy
        amount = (
            s.quote_cents
            if s.approval_resume == "work_order" and s.quote_cents
            else s.estimate_cents
        )
        category_requires = (
            policy.triage.categories[IssueCategory(s.category)].approval_required
            and not s.approved_once
            and not self._is_emergency()
        )
        if amount > self._authorised_limit() or category_requires:
            s.approval_round += 1
            s.approval_amount_cents = amount
            s.approval = ChainState(started_at=workflow.now())
            s.approval_decision = None
            reason = "category requires approval" if category_requires else "estimate exceeds limit"
            self._note(
                "approval_requested", f"Approval required for ${amount / 100:,.2f} ({reason})"
            )
            self._enter("approval")
            return
        if s.approval_resume == "sourcing":
            self._start_sourcing(first_vendor=None)
        self._enter(s.approval_resume)

    async def _approval(self) -> None:
        s, policy = self.s, self.policy
        state = s.approval
        assert state is not None
        decision = s.approval_decision
        if decision is not None:
            who = decision.actor.display_name or decision.actor.id
            if decision.approved:
                s.authorised_cents = decision.approved_amount_cents or s.approval_amount_cents
                s.approved_once = True
                self._note(
                    "approved",
                    f"Approved up to ${s.authorised_cents / 100:,.2f} by {who}",
                    decision.actor,
                )
                if s.approval_resume == "sourcing":
                    self._start_sourcing(first_vendor=None)
                self._enter(s.approval_resume)
            else:
                self._note(
                    "rejected",
                    f"Rejected by {who}: {decision.reason or 'no reason given'}",
                    decision.actor,
                )
                await self._finish_rejected()
            return
        chain = policy.approval.notify_chain
        step_prefix = f"approval.{s.approval_round}"
        out: list[OutboundMessage] = []
        while (
            state.next_step < len(chain)
            and self._chain_due(chain, state, state.next_step) <= workflow.now()
        ):
            contact = chain[state.next_step].contact
            body = tpl.approval_request(
                policy.conversation,
                summary=tpl.summarize(self._inp.issue.description, 80),
                location=self._location,
                amount_cents=s.approval_amount_cents,
                request_ref=self._ref,
            )
            out += self._staff_messages(
                contact,
                kind="approval_request",
                step=f"{step_prefix}.{state.next_step}",
                body=body,
                urgent=False,
            )
            state.notified.append(contact)
            state.last_notified_at = workflow.now()
            state.next_step += 1
            self._note("approval_notified", f"Approval requested from {contact}")
        reminder_due = None
        if state.last_notified_at is not None and state.reminders_sent < MAX_APPROVAL_REMINDERS:
            reminder_due = state.last_notified_at + policy.approval.reminder_after
            if reminder_due <= workflow.now():
                state.reminders_sent += 1
                body = tpl.approval_reminder(policy.conversation, self._ref)
                for contact in dict.fromkeys(state.notified):
                    reminder = self._staff_messages(
                        contact,
                        kind="approval_reminder",
                        step=f"{step_prefix}.reminder",
                        body=body,
                        urgent=False,
                    )
                    for m in reminder:
                        m.attempt = state.reminders_sent
                    out += reminder
                state.last_notified_at = workflow.now()
                self._note("approval_reminder", f"Approval reminder {state.reminders_sent} sent")
                reminder_due = (
                    state.last_notified_at + policy.approval.reminder_after
                    if state.reminders_sent < MAX_APPROVAL_REMINDERS
                    else None
                )
        await self._send(out)
        candidates = [d for d in (reminder_due,) if d is not None]
        if state.next_step < len(chain):
            candidates.append(self._chain_due(chain, state, state.next_step))
        await self._sync()
        await self._wait(lambda: s.approval_decision is not None, min(candidates, default=None))

    async def _finish_rejected(self) -> None:
        s = self.s
        await self._withdraw_prompts("rejected")
        if "vendor_booked" in s.compensations and s.vendor is not None and s.job_code is not None:
            body = tpl.vendor_cancelled(self.policy.conversation, s.job_code)
            await self._send(self._vendor_message(s.vendor, "vendor_cancelled", "rejected", body))
        if s.pms_service_request_ref:
            await self._pms(
                ACTIVITY_PMS_UPDATE,
                PmsUpdate(
                    self._wf_id,
                    "rejected",
                    "service_request",
                    s.pms_service_request_ref,
                    status="cancelled",
                    note="Rejected at approval",
                ),
            )
        await self._send(
            self._tenant_message(
                "rejected", "rejected", tpl.tenant_rejected(self.policy.conversation)
            )
        )
        s.closed_at = workflow.now()
        self._enter("rejected")

    # ---- sourcing ---------------------------------------------------------------------------

    def _start_sourcing(self, *, first_vendor: str | None) -> None:
        vendors = self.policy.vendors.vendors_for(self.s.trade, self._inp.property_ref)
        if first_vendor is not None:
            vendors = [first_vendor, *[v for v in vendors if v != first_vendor]]
        self.s.candidates = vendors
        self.s.candidate_index = 0
        self.s.offer = None

    def _offer_windows(self, after: datetime) -> list[TimeWindow]:
        sched = self.policy.scheduling
        if self._is_emergency():
            pairs = calendar.wall_clock_windows(
                after, sched.windows_to_offer, sched.window_length, self._tz
            )
        else:
            hours = self.policy.business_hours_for(self._inp.property_ref)
            lead = calendar.next_business_open(after, hours)
            pairs = calendar.offer_windows(lead, sched.windows_to_offer, sched.window_length, hours)
        return [TimeWindow(a, b) for a, b in pairs]

    def _offer_deadline(self, now: datetime) -> datetime:
        vp = self.policy.vendors
        if self._is_emergency():
            return now + vp.emergency_offer_timeout
        if vp.offer_timeout_in_business_hours:
            hours = self.policy.business_hours_for(self._inp.property_ref)
            return calendar.add_business_time(now, vp.offer_timeout, hours)
        return now + vp.offer_timeout

    async def _sourcing(self) -> None:
        s = self.s
        if s.offer is None:
            await self._send_next_offer()
            return
        offer = s.offer
        response = self._take_response(offer)
        if response is not None:
            await self._close_offer(
                offer, "accepted" if response.accepted else "declined", response
            )
            who = offer.vendor.display_name or offer.vendor_ref
            if not response.accepted:
                self._note("offer_declined", f"{who} declined job {offer.code}")
                s.offer = None
                s.candidate_index += 1
                return
            chosen = [
                w for w in response.proposed_windows if w.end > workflow.now()
            ] or offer.windows
            s.vendor_ref, s.vendor, s.job_code = offer.vendor_ref, offer.vendor, offer.code
            s.proposed_windows = chosen
            s.quote_cents = response.quote_cents
            s.offer = None
            s.compensations.append("vendor_booked")
            self._sla_met("acknowledge")
            self._note(
                "offer_accepted", f"{who} accepted job {offer.code}", data={"windows": len(chosen)}
            )
            if response.quote_cents is not None and response.quote_cents > self._authorised_limit():
                s.approval_resume = "work_order"
                self._enter("approval_check")
            else:
                self._enter("work_order")
            return
        if workflow.now() >= offer.deadline:
            await self._close_offer(offer, "expired", None)
            self._note(
                "offer_expired",
                f"No response from {offer.vendor.display_name or offer.vendor_ref} by the deadline",
            )
            s.offer = None
            s.candidate_index += 1
            return
        await self._sync()
        await self._wait(
            lambda: any(r.offer_id == offer.offer_id for r in s.inbox_responses), offer.deadline
        )

    def _take_response(self, offer: OfferState) -> ContractorResponse | None:
        s = self.s
        match = None
        for r in list(s.inbox_responses):
            s.inbox_responses.remove(r)
            if r.offer_id == offer.offer_id and match is None:
                match = r
            else:
                self._note("response_ignored", f"Response for offer {r.offer_id} is not current")
        return match

    async def _send_next_offer(self) -> None:
        s = self.s
        if s.candidate_index >= len(s.candidates):
            self._flag("needs_manual_assignment")
            self._note("sourcing_exhausted", "No vendor accepted; waiting for manual assignment")
            await self._notify_operator(
                "no vendor accepted the job; assign one manually", f"manual.{s.round}"
            )
            self._enter("manual")
            return
        vendor_ref = s.candidates[s.candidate_index]
        now = workflow.now()
        deadline = self._offer_deadline(now)
        windows = self._offer_windows(now)
        created: OfferCreated = await self._act(
            ACTIVITY_CREATE_VENDOR_OFFER,
            OfferSpec(
                self._inp.portfolio_id, self._inp.request_id, vendor_ref, s.round, now, deadline
            ),
            OfferCreated,
        )
        offer = OfferState(
            created.offer_id, vendor_ref, created.code, now, deadline, windows, created.vendor
        )
        if not created.reachable:
            await self._close_offer(offer, "withdrawn", None)
            self._note("vendor_unreachable", f"No contact details for vendor {vendor_ref}")
            s.candidate_index += 1
            return
        step = f"offer.r{s.round}.{s.candidate_index}"
        offer.prompt_id = await self._issue_prompt(
            step, "vendor_offer", created.vendor, deadline, code=created.code, options=windows
        )
        body = tpl.vendor_offer(
            self.policy.conversation,
            summary=tpl.summarize(self._inp.issue.description, 100),
            location=self._location,
            severity=s.severity,
            code=created.code,
            windows=windows,
            tz=self._tz,
        )
        s.offer = offer
        await self._send(
            self._vendor_message(
                created.vendor, "vendor_offer", step, body, urgent=self._is_emergency()
            )
        )
        self._note(
            "offer_sent",
            f"Offered job {created.code} to {created.vendor.display_name or vendor_ref}",
            data={"vendor_ref": vendor_ref, "deadline": deadline.isoformat()},
        )

    async def _close_offer(
        self, offer: OfferState, status: str, response: ContractorResponse | None
    ) -> None:
        payload = None
        if response is not None:
            payload = {
                "response_id": response.response_id,
                "accepted": response.accepted,
                "windows": [
                    [w.start.isoformat(), w.end.isoformat()] for w in response.proposed_windows
                ],
                "quote_cents": response.quote_cents,
            }
        await self._act(
            ACTIVITY_EXPIRE_OFFER, OfferClose(offer.offer_id, status, workflow.now(), payload)
        )
        if offer.prompt_id:
            await self._withdraw_prompts(f"offer {status}", [offer.prompt_id])

    async def _manual(self) -> None:
        await self._sync()
        await self._wait(lambda: False, None)

    async def _apply_assignment(self, cmd: AssignVendorCommand) -> None:
        s = self.s
        if s.offer is not None:
            await self._withdraw_offer(s.offer, f"assign.{cmd.command_id}")
            s.offer = None
        now = workflow.now()
        created: OfferCreated = await self._act(
            ACTIVITY_CREATE_VENDOR_OFFER,
            OfferSpec(
                self._inp.portfolio_id, self._inp.request_id, cmd.vendor_ref, s.round, now, now
            ),
            OfferCreated,
        )
        await self._act(
            ACTIVITY_EXPIRE_OFFER,
            OfferClose(
                created.offer_id,
                "accepted",
                now,
                {"assigned_by": cmd.actor.id, "command_id": cmd.command_id},
            ),
        )
        s.vendor_ref, s.vendor, s.job_code = cmd.vendor_ref, created.vendor, created.code
        s.quote_cents = cmd.quote_cents
        s.manual_window = cmd.window
        s.proposed_windows = []
        s.compensations.append("vendor_booked")
        self._sla_met("acknowledge")
        self._note(
            "vendor_assigned",
            f"Vendor {created.vendor.display_name or cmd.vendor_ref} assigned by "
            f"{cmd.actor.display_name or cmd.actor.id}",
            cmd.actor,
        )
        self._enter("work_order")

    async def _withdraw_offer(self, offer: OfferState, step: str) -> None:
        await self._close_offer(offer, "withdrawn", None)
        body = tpl.vendor_offer_withdrawn(self.policy.conversation, offer.code)
        await self._send(self._vendor_message(offer.vendor, "offer_withdrawn", step, body))
        self._note("offer_withdrawn", f"Offer {offer.code} withdrawn")

    # ---- work order and scheduling --------------------------------------------------------

    async def _work_order(self) -> None:
        s = self.s
        if s.pms_service_request_ref and s.vendor_ref and s.pms_work_order_ref is None:
            result = await self._pms(
                ACTIVITY_PMS_CREATE_WORK_ORDER,
                PmsWorkOrder(
                    workflow_id=self._wf_id,
                    step=f"work_order.r{s.round}",
                    service_request_ref=s.pms_service_request_ref,
                    vendor_ref=s.vendor_ref,
                    title=s.title,
                    description=self._inp.issue.description,
                    scheduled_start=s.manual_window.start if s.manual_window else None,
                    not_to_exceed_cents=self._authorised_limit(),
                ),
            )
            if result is not None and result.ref is not None:
                s.pms_work_order_ref = result.ref
                s.compensations.append("pms_work_order")
                self._note("pms_work_order", f"PMS work order {result.ref}")
        if s.manual_window is not None:
            s.schedule = s.manual_window
            s.manual_window = None
            await self._confirm_schedule()
        else:
            s.slot_prompt = None
            self._enter("scheduling")

    async def _scheduling(self) -> None:
        s, sched = self.s, self.policy.scheduling
        now = workflow.now()
        sp = s.slot_prompt
        if sp is None:
            windows = [w for w in s.proposed_windows if w.start > now] or self._offer_windows(now)
            deadline = now + sched.tenant_response_timeout
            step = f"slots.r{s.round}.s{s.sched_round}"
            prompt_id = await self._issue_prompt(
                step, "slot_selection", self._tenant_party(), deadline, options=windows
            )
            body = tpl.tenant_slot_prompt(
                self.policy.conversation, self._inp.unit_label, windows, self._tz
            )
            await self._send(self._tenant_message("slot_prompt", step, body))
            s.slot_prompt = SlotPromptState(
                prompt_id, windows, now, now + sched.tenant_reminder_after, deadline
            )
            self._note("slots_offered", f"Offered {len(windows)} visit windows to the tenant")
            return
        selection = self._take_selection(sp)
        if selection is not None:
            s.schedule = sp.windows[selection.option_index]
            await self._withdraw_prompts("slot selected", [sp.prompt_id] if sp.prompt_id else [])
            tenant = ActorRef("tenant", self._inp.tenant_ref or "tenant", self._inp.tenant_name)
            self._note(
                "slot_selected", f"Tenant chose {tpl.format_window(s.schedule, self._tz)}", tenant
            )
            await self._confirm_schedule()
            return
        step = f"slots.r{s.round}.s{s.sched_round}"
        if not sp.reminded and now >= sp.reminder_at:
            sp.reminded = True
            body = tpl.tenant_slot_reminder(self.policy.conversation, sp.windows, self._tz)
            await self._send(self._tenant_message("slot_reminder", step, body))
            self._note("slot_reminder", "Reminded tenant to choose a visit time")
        if not sp.escalated and now >= sp.deadline:
            sp.escalated = True
            self._flag("tenant_unresponsive")
            self._note(
                "tenant_unresponsive", "Tenant has not chosen a visit time; operator notified"
            )
            await self._notify_operator("tenant has not chosen a visit time", f"{step}.timeout")
        upcoming = [
            t
            for t, done in ((sp.reminder_at, sp.reminded), (sp.deadline, sp.escalated))
            if not done
        ]
        await self._sync()
        await self._wait(
            lambda: any(self._selection_matches(sp, x) for x in s.inbox_slots),
            min(upcoming, default=None),
        )

    @staticmethod
    def _selection_matches(sp: SlotPromptState, sel: SlotSelection) -> bool:
        return (
            sp.prompt_id is None or sel.prompt_id == sp.prompt_id
        ) and 0 <= sel.option_index < len(sp.windows)

    def _take_selection(self, sp: SlotPromptState) -> SlotSelection | None:
        match = None
        for sel in list(self.s.inbox_slots):
            self.s.inbox_slots.remove(sel)
            if match is None and self._selection_matches(sp, sel):
                match = sel
            else:
                self._note(
                    "selection_ignored",
                    f"Slot selection {sel.selection_id} does not match the open prompt",
                )
        return match

    async def _confirm_schedule(self) -> None:
        s = self.s
        assert s.schedule is not None
        assert s.vendor is not None
        assert s.job_code is not None
        conv = self.policy.conversation
        step = f"booked.r{s.round}.s{s.sched_round}"
        vendor_body = tpl.vendor_booked(
            conv,
            code=s.job_code,
            location=self._location,
            window=s.schedule,
            tz=self._tz,
            tenant_name=self._inp.tenant_name,
            tenant_phone=self._inp.contact.phone,
            access_notes=self._inp.issue.access_notes,
        )
        tenant_body = tpl.tenant_confirmed(conv, s.vendor.display_name, s.schedule, self._tz)
        await self._send(
            self._vendor_message(s.vendor, "booking", step, vendor_body)
            + self._tenant_message("booking", step, tenant_body)
        )
        if s.pms_work_order_ref:
            await self._pms(
                ACTIVITY_PMS_UPDATE,
                PmsUpdate(
                    self._wf_id,
                    step,
                    "work_order",
                    s.pms_work_order_ref,
                    status="in_progress",
                    scheduled_start=s.schedule.start,
                ),
            )
        s.reminders_done = []
        s.completion_prompted = False
        self._sla_met("acknowledge")
        self._sla_met("schedule")
        self._note("scheduled", f"Visit scheduled {tpl.format_window(s.schedule, self._tz)}")
        self._enter("scheduled")

    async def _reschedule(self, cmd: RescheduleCommand) -> None:
        s = self.s
        await self._withdraw_prompts("rescheduled")
        step = f"reschedule.{cmd.command_id}"
        conv = self.policy.conversation
        out = self._tenant_message("reschedule", step, tpl.tenant_reschedule(conv))
        if s.vendor is not None and s.job_code is not None and s.schedule is not None:
            out += self._vendor_message(
                s.vendor, "reschedule", step, tpl.vendor_rescheduled(conv, s.job_code)
            )
        await self._send(out)
        s.sched_round += 1
        s.schedule = None
        s.slot_prompt = None
        s.completion_prompted = False
        self._note("rescheduled", f"Reschedule requested: {cmd.reason}", cmd.actor)
        self._enter("scheduling")

    # ---- visit, completion and verification ------------------------------------------------

    async def _scheduled(self) -> None:
        s, policy = self.s, self.policy
        assert s.schedule is not None
        assert s.vendor is not None
        assert s.job_code is not None
        if s.inbox_completions:
            report = s.inbox_completions.pop(0)
            s.inbox_completions.clear()
            await self._on_completion(report)
            return
        now = workflow.now()
        conv = policy.conversation
        out: list[OutboundMessage] = []
        upcoming: list[datetime] = []
        for idx, offset in enumerate(policy.scheduling.appointment_reminders):
            if idx in s.reminders_done:
                continue
            at = s.schedule.start - offset
            if at > now:
                upcoming.append(at)
                continue
            s.reminders_done.append(idx)
            if now < s.schedule.start:
                step = f"appt.r{s.round}.s{s.sched_round}.{idx}"
                out += self._tenant_message(
                    "appointment_reminder",
                    step,
                    tpl.tenant_appointment_reminder(conv, s.schedule, self._tz),
                )
                out += self._vendor_message(
                    s.vendor,
                    "appointment_reminder",
                    step,
                    tpl.vendor_appointment_reminder(conv, s.job_code, s.schedule, self._tz),
                )
                self._note("appointment_reminder", f"Appointment reminder sent ({offset} before)")
        if not s.completion_prompted:
            if now >= s.schedule.end:
                s.completion_prompted = True
                step = f"completion.r{s.round}.s{s.sched_round}"
                await self._issue_prompt(
                    step, "completion_check", s.vendor, now + timedelta(days=7), code=s.job_code
                )
                out += self._vendor_message(
                    s.vendor,
                    "completion_check",
                    step,
                    tpl.vendor_completion_check(conv, s.job_code),
                )
            else:
                upcoming.append(s.schedule.end)
        await self._send(out)
        await self._sync()
        await self._wait(lambda: bool(s.inbox_completions), min(upcoming, default=None))

    async def _on_completion(self, report: CompletionReport) -> None:
        s, policy = self.s, self.policy
        await self._record_decision(
            command_id=f"completion:{report.report_id}",
            kind="completion",
            outcome="reported",
            actor=report.by,
            reason=report.notes,
        )
        await self._withdraw_prompts("completion reported")
        self._note(
            "completed",
            f"Completion reported by {report.by.display_name or report.by.id}",
            report.by,
        )
        if not policy.verification.enabled:
            self._enter("closing")
            return
        now = workflow.now()
        deadline = now + policy.verification.response_timeout
        step = f"verify.r{s.round}"
        prompt_id = await self._issue_prompt(step, "verification", self._tenant_party(), deadline)
        await self._send(
            self._tenant_message("verification", step, tpl.tenant_verification(policy.conversation))
        )
        s.verification = VerificationState(prompt_id, now, deadline)
        self._enter("verification")

    async def _verification(self) -> None:
        s, policy = self.s, self.policy
        v = s.verification
        assert v is not None
        if s.inbox_verifications:
            resp = s.inbox_verifications.pop(0)
            s.inbox_verifications.clear()
            tenant = ActorRef("tenant", self._inp.tenant_ref or "tenant", self._inp.tenant_name)
            await self._record_decision(
                command_id=f"verification:{resp.response_id}",
                kind="verification",
                outcome="resolved" if resp.resolved else "not_resolved",
                actor=tenant,
                reason=resp.note,
            )
            await self._withdraw_prompts("verification answered")
            if resp.resolved:
                self._note("verified", "Tenant confirmed the repair", tenant)
                self._enter("closing")
                return
            self._note(
                "not_resolved", "Tenant reports the problem is not fixed; re-sourcing", tenant
            )
            self._flag("reopened")
            step = f"verify.r{s.round}.no"
            await self._send(
                self._tenant_message(
                    "not_resolved", step, tpl.tenant_not_resolved(policy.conversation)
                )
            )
            if s.pms_work_order_ref:
                await self._pms(
                    ACTIVITY_PMS_UPDATE,
                    PmsUpdate(
                        self._wf_id,
                        step,
                        "work_order",
                        s.pms_work_order_ref,
                        note="Tenant reports the problem is not resolved",
                    ),
                )
            previous = s.vendor_ref
            s.round += 1
            s.vendor_ref = s.vendor = s.job_code = None
            s.schedule = None
            s.slot_prompt = None
            s.verification = None
            s.proposed_windows = []
            s.pms_work_order_ref = None
            s.compensations = [
                c for c in s.compensations if c not in ("vendor_booked", "pms_work_order")
            ]
            # Not fixed is a new commitment to the tenant: the schedule clock restarts.
            s.sla_schedule = SlaClock(
                workflow.now() + self._sla_target("schedule", Severity(s.severity))
            )
            self._start_sourcing(first_vendor=previous)
            self._enter("sourcing")
            return
        if not v.timed_out and workflow.now() >= v.deadline:
            v.timed_out = True
            self._flag("verification_timeout")
            if policy.verification.on_timeout == "close":
                self._note("verification_timeout", "No answer from the tenant; closing per policy")
                await self._withdraw_prompts("verification timed out")
                self._enter("closing")
                return
            self._note("verification_timeout", "No answer from the tenant; operator notified")
            await self._notify_operator(
                "tenant did not confirm the repair", f"verify.r{s.round}.timeout"
            )
        await self._sync()
        await self._wait(lambda: bool(s.inbox_verifications), None if v.timed_out else v.deadline)

    async def _closing(self) -> None:
        s = self.s
        for target, ref in (
            ("work_order", s.pms_work_order_ref),
            ("service_request", s.pms_service_request_ref),
        ):
            if ref:
                await self._pms(
                    ACTIVITY_PMS_UPDATE,
                    PmsUpdate(
                        self._wf_id,
                        "close",
                        target,
                        ref,
                        status="completed",
                        note="Closed by Relay",
                    ),
                )
        await self._send(
            self._tenant_message("closed", "close", tpl.tenant_closed(self.policy.conversation))
        )
        s.closed_at = workflow.now()
        self._note("closed", "Request closed")
        self._enter("closed")

    # ---- cancellation ----------------------------------------------------------------------

    async def _cancel(self) -> None:
        """Run the compensation stack once: withdraw the open offer and prompts, cancel PMS
        records (newest first), tell the booked vendor and the tenant."""
        s = self.s
        cmd = s.cancel
        assert cmd is not None
        if s.compensated:
            return
        s.compensated = True
        step = "cancel"
        conv = self.policy.conversation
        if s.offer is not None:
            await self._withdraw_offer(s.offer, step)
            s.offer = None
        await self._withdraw_prompts("cancelled")
        out: list[OutboundMessage] = []
        for item in reversed(s.compensations):
            if item == "vendor_booked" and s.vendor is not None and s.job_code is not None:
                out += self._vendor_message(
                    s.vendor, "vendor_cancelled", step, tpl.vendor_cancelled(conv, s.job_code)
                )
            elif item == "pms_work_order" and s.pms_work_order_ref:
                await self._pms(
                    ACTIVITY_PMS_UPDATE,
                    PmsUpdate(
                        self._wf_id,
                        step,
                        "work_order",
                        s.pms_work_order_ref,
                        status="cancelled",
                        note=cmd.reason,
                    ),
                )
            elif item == "pms_service_request" and s.pms_service_request_ref:
                await self._pms(
                    ACTIVITY_PMS_UPDATE,
                    PmsUpdate(
                        self._wf_id,
                        step,
                        "service_request",
                        s.pms_service_request_ref,
                        status="cancelled",
                        note=cmd.reason,
                    ),
                )
        s.compensations = []
        if cmd.notify_tenant:
            out += self._tenant_message("cancelled", step, tpl.tenant_cancelled(conv))
        await self._send(out)
        s.closed_at = workflow.now()
        self._note(
            "cancelled",
            f"Cancelled by {cmd.actor.display_name or cmd.actor.id}: {cmd.reason}",
            cmd.actor,
        )
        self._enter("cancelled")

    # ---- signals (facts from parties) -------------------------------------------------------

    def _first_time(self, signal_id: str) -> bool:
        if signal_id in self.s.seen_signals:
            return False
        self.s.seen_signals.append(signal_id)
        del self.s.seen_signals[:-MAX_SEEN_SIGNAL_IDS]
        return True

    @workflow.signal(name=SIGNAL_TENANT_MESSAGE)
    def tenant_message(self, message: TenantMessage) -> None:
        if self._first_time(f"msg:{message.message_id}"):
            self.s.inbox_messages.append(message)

    @workflow.signal(name=SIGNAL_CONTRACTOR_RESPONSE)
    def contractor_response(self, response: ContractorResponse) -> None:
        if self._first_time(f"resp:{response.response_id}"):
            self.s.inbox_responses.append(response)

    @workflow.signal(name=SIGNAL_SLOT_SELECTED)
    def slot_selected(self, selection: SlotSelection) -> None:
        if self._first_time(f"slot:{selection.selection_id}"):
            self.s.inbox_slots.append(selection)

    # Completion and verification answers only mean something in their own phase. Out of
    # phase they are noted and dropped without marking the id as seen, so a party (or the
    # inbox router) re-sending the same fact later is still applied.

    def _effective_phase(self) -> str:
        """The lifecycle phase, looking through an emergency that interrupted it: facts for
        the interrupted phase are buffered and applied once it resumes."""
        s = self.s
        if s.phase == "emergency" and s.emergency_resume is not None:
            return s.emergency_resume
        return s.phase

    @workflow.signal(name=SIGNAL_COMPLETION_REPORTED)
    def completion_reported(self, report: CompletionReport) -> None:
        if self._effective_phase() != "scheduled":
            self._note(
                "signal_ignored", f"Completion report {report.report_id} outside a scheduled visit"
            )
        elif self._first_time(f"done:{report.report_id}"):
            self.s.inbox_completions.append(report)

    @workflow.signal(name=SIGNAL_VERIFICATION_RESPONSE)
    def verification_response(self, response: VerificationResponse) -> None:
        if self._effective_phase() != "verification":
            self._note(
                "signal_ignored", f"Verification answer {response.response_id} not expected now"
            )
        elif self._first_time(f"verify:{response.response_id}"):
            self.s.inbox_verifications.append(response)

    # ---- updates (commands from authorised humans) -----------------------------------------

    def _remember(self, command_id: str, result: CommandResult) -> CommandResult:
        self.s.command_results[command_id] = result
        while len(self.s.command_results) > MAX_COMMAND_RESULTS:
            del self.s.command_results[next(iter(self.s.command_results))]
        return result

    def _require_roles(self, actor: ActorRef, allowed: set[str], what: str) -> None:
        if not allowed.intersection(actor.roles):
            raise _reject(f"{what} requires one of the roles: {', '.join(sorted(allowed))}")

    def _require_stage(self, *stages: RequestStage) -> None:
        if RequestStage(self.s.stage) not in stages:
            names = ", ".join(st.value for st in stages)
            raise _reject(f"not allowed in stage {self.s.stage} (allowed: {names})")

    def _require_policy(self) -> Policy:
        if self._policy is None:
            raise _reject("request is still starting; retry shortly")
        return self._policy

    @workflow.update(name=UPDATE_DECIDE_APPROVAL)
    async def decide_approval(self, decision: ApprovalDecision) -> CommandResult:
        if decision.command_id in self.s.command_results:
            return self.s.command_results[decision.command_id]
        self.s.approval_decision = decision
        outcome = "approved" if decision.approved else "rejected"
        amount = (
            (decision.approved_amount_cents or self.s.approval_amount_cents)
            if decision.approved
            else None
        )
        result = self._remember(decision.command_id, CommandResult(True, self.s.stage, outcome))
        await self._record_decision(
            command_id=decision.command_id,
            kind="approval",
            outcome=outcome,
            actor=decision.actor,
            reason=decision.reason,
            amount_cents=amount,
        )
        return result

    @decide_approval.validator
    def _validate_approval(self, decision: ApprovalDecision) -> None:
        if decision.command_id in self.s.command_results:
            return
        policy = self._require_policy()
        self._require_stage(RequestStage.AWAITING_APPROVAL)
        if self.s.approval_decision is not None:
            raise _reject("approval already decided")
        rules = [r for r in policy.approval.approvers if r.role.value in decision.actor.roles]
        if not rules:
            allowed = sorted({r.role.value for r in policy.approval.approvers})
            raise _reject(f"approval requires one of the roles: {', '.join(allowed)}")
        if decision.approved:
            amount = decision.approved_amount_cents or self.s.approval_amount_cents
            if amount <= 0:
                raise _reject("approved amount must be positive")
            limits = [r.max_amount_cents for r in rules]
            limit = None if None in limits else max(x for x in limits if x is not None)
            if limit is not None and amount > limit:
                raise _reject(
                    f"approved amount ${amount / 100:,.2f} exceeds the actor's limit "
                    f"${limit / 100:,.2f}"
                )

    @workflow.update(name=UPDATE_ACKNOWLEDGE_EMERGENCY)
    async def acknowledge_emergency(self, ack: EmergencyAck) -> CommandResult:
        if ack.command_id in self.s.command_results:
            return self.s.command_results[ack.command_id]
        self.s.ack = ack
        result = self._remember(ack.command_id, CommandResult(True, self.s.stage, "acknowledged"))
        await self._record_decision(
            command_id=ack.command_id,
            kind="emergency_ack",
            outcome="acknowledged",
            actor=ack.actor,
            reason=ack.note,
            amount_cents=self.policy.safety.emergency_nte_cents,
        )
        return result

    @acknowledge_emergency.validator
    def _validate_ack(self, ack: EmergencyAck) -> None:
        if ack.command_id in self.s.command_results:
            return
        self._require_policy()
        self._require_stage(RequestStage.AWAITING_EMERGENCY_ACK)
        if self.s.ack is not None:
            raise _reject("emergency already acknowledged")
        self._require_roles(ack.actor, _ACK_ROLES, "acknowledging an emergency")

    @workflow.update(name=UPDATE_CANCEL)
    async def cancel(self, command: CancelCommand) -> CommandResult:
        if command.command_id in self.s.command_results:
            return self.s.command_results[command.command_id]
        self.s.cancel = command
        await workflow.wait_condition(self._terminal)
        cancelled = self.s.stage == RequestStage.CANCELLED.value and self.s.cancel is command
        outcome = "cancelled" if cancelled else f"superseded:{self.s.stage}"
        await self._record_decision(
            command_id=command.command_id,
            kind="cancellation",
            outcome=outcome,
            actor=command.actor,
            reason=command.reason,
        )
        message = (
            "cancelled" if cancelled else f"request reached {self.s.stage} before cancellation"
        )
        return self._remember(command.command_id, CommandResult(cancelled, self.s.stage, message))

    @cancel.validator
    def _validate_cancel(self, command: CancelCommand) -> None:
        if command.command_id in self.s.command_results:
            return
        self._require_roles(command.actor, _STAFF_ROLES, "cancelling a request")
        if self._terminal():
            raise _reject(f"request is already {self.s.stage}")
        if self.s.cancel is not None:
            raise _reject("cancellation already in progress")
        if not command.reason.strip():
            raise _reject("a cancellation reason is required")

    @workflow.update(name=UPDATE_RESCHEDULE)
    async def reschedule(self, command: RescheduleCommand) -> CommandResult:
        if command.command_id in self.s.command_results:
            return self.s.command_results[command.command_id]
        self.s.pending_reschedule = command
        result = self._remember(
            command.command_id, CommandResult(True, self.s.stage, "rescheduling")
        )
        await self._record_decision(
            command_id=command.command_id,
            kind="reschedule",
            outcome="accepted",
            actor=command.actor,
            reason=command.reason,
        )
        return result

    @reschedule.validator
    def _validate_reschedule(self, command: RescheduleCommand) -> None:
        if command.command_id in self.s.command_results:
            return
        self._require_policy()
        self._require_roles(command.actor, _STAFF_ROLES, "rescheduling")
        self._require_stage(RequestStage.SCHEDULING, RequestStage.SCHEDULED)
        if self.s.phase == "work_order":
            raise _reject("vendor booking is still being recorded; retry shortly")
        if self.s.pending_reschedule is not None or self.s.cancel is not None:
            raise _reject("another command is in progress")

    @workflow.update(name=UPDATE_ASSIGN_VENDOR)
    async def assign_vendor(self, command: AssignVendorCommand) -> CommandResult:
        if command.command_id in self.s.command_results:
            return self.s.command_results[command.command_id]
        self.s.pending_assignment = command
        result = self._remember(command.command_id, CommandResult(True, self.s.stage, "assigning"))
        await self._record_decision(
            command_id=command.command_id,
            kind="vendor_assignment",
            outcome="assigned",
            actor=command.actor,
            reason=command.vendor_ref,
            amount_cents=command.quote_cents,
        )
        return result

    @assign_vendor.validator
    def _validate_assign(self, command: AssignVendorCommand) -> None:
        if command.command_id in self.s.command_results:
            return
        self._require_policy()
        self._require_roles(command.actor, _STAFF_ROLES, "assigning a vendor")
        self._require_stage(RequestStage.SOURCING, RequestStage.AWAITING_MANUAL_ASSIGNMENT)
        if self.s.phase not in ("sourcing", "manual"):
            raise _reject("vendor selection is already being finalised")
        if self.s.pending_assignment is not None or self.s.cancel is not None:
            raise _reject("another command is in progress")
        if command.vendor_ref.count(":") != 2:
            raise _reject("vendor_ref must be an external reference 'system:kind:id'")
        if command.window is not None and command.window.end <= command.window.start:
            raise _reject("window end must be after its start")
        if command.quote_cents is not None and command.quote_cents > self._authorised_limit():
            raise _reject(
                f"quote ${command.quote_cents / 100:,.2f} exceeds the authorised amount "
                f"${self._authorised_limit() / 100:,.2f}; obtain approval first"
            )

    # ---- query --------------------------------------------------------------------------------

    @workflow.query(name=QUERY_SNAPSHOT)
    def snapshot(self) -> RequestSnapshot:
        s = self.s
        return RequestSnapshot(
            request_id=self._inp.request_id,
            workflow_id=self._wf_id,
            stage=s.stage,
            severity=s.severity,
            category=s.category,
            title=s.title,
            policy_version=self._inp.policy_version,
            pending=self._pending_actions(),
            timeline=[
                TimelineEntry(e.entry_id, e.at, e.kind, e.actor, e.summary) for e in s.timeline
            ],
            vendor_ref=s.vendor_ref,
            schedule=s.schedule,
            duplicate_of=s.duplicate_of,
            flags=list(s.flags),
        )

    def _pending_actions(self) -> list[PendingAction]:
        s = self.s
        if self._policy is None or self._terminal():
            return []
        policy = self._policy
        if s.phase == "emergency" and s.emergency is not None:
            chain = policy.safety.on_call_chain
            nxt = (
                self._chain_due(chain, s.emergency, s.emergency.next_step)
                if s.emergency.next_step < len(chain)
                else None
            )
            return [
                PendingAction(
                    "emergency_ack", s.emergency.started_at, nxt, "acknowledge the emergency"
                )
            ]
        if s.phase == "approval" and s.approval is not None:
            due = (
                s.approval.last_notified_at + policy.approval.reminder_after
                if s.approval.last_notified_at is not None
                else None
            )
            return [
                PendingAction(
                    "approval", s.approval.started_at, due, f"${s.approval_amount_cents / 100:,.2f}"
                )
            ]
        if s.phase == "sourcing" and s.offer is not None:
            return [
                PendingAction(
                    "vendor_response", s.offer.offered_at, s.offer.deadline, s.offer.vendor_ref
                )
            ]
        if s.phase == "manual":
            return [PendingAction("manual_assignment", s.phase_since, None, "no vendor accepted")]
        if s.phase == "scheduling" and s.slot_prompt is not None:
            sp = s.slot_prompt
            return [
                PendingAction(
                    "tenant_slot", sp.issued_at, sp.deadline, f"{len(sp.windows)} windows offered"
                )
            ]
        if s.phase == "scheduled" and s.schedule is not None:
            return [PendingAction("completion", s.schedule.start, None, s.vendor_ref or "")]
        if s.phase == "verification" and s.verification is not None:
            v = s.verification
            return [
                PendingAction("verification", v.issued_at, None if v.timed_out else v.deadline, "")
            ]
        return []
