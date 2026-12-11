"""Maintenance workflow scenarios in Temporal's time-skipping environment with recording fake
activities. Timer-driven behaviour is asserted on the workflow time each message batch was
composed at (``MessageBatch.at``), which is exact under time skipping."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from temporalio.client import WorkflowHistory, WorkflowUpdateStage
from temporalio.worker import Replayer

from relay.workflows.contracts import (
    UPDATE_CANCEL,
    UPDATE_RESCHEDULE,
    ActorRef,
    ApprovalDecision,
    AssignVendorCommand,
    CancelCommand,
    CommandResult,
    ContractorResponse,
    EmergencyAck,
    RescheduleCommand,
    SafetyPrecheck,
    TenantMessage,
    TimeWindow,
    workflow_id_for,
)
from relay.workflows.maintenance.models import ClassifyResult, DuplicateFound
from relay.workflows.maintenance.worker import workflow_runner
from relay.workflows.maintenance.workflow import MaintenanceRequestWorkflow
from tests.workflows.fakes import (
    APPROVER,
    ON_CALL,
    OPERATOR,
    Harness,
    RecordingActivities,
    example_policy,
    harness,
    make_input,
)

pytestmark = pytest.mark.temporal

HISTORIES: list[WorkflowHistory] = []


async def _capture(h: Harness, rid: str) -> None:
    HISTORIES.append(await h.handles[rid].fetch_history())


def _close_to(actual: datetime, expected: datetime, tolerance_s: float = 3) -> bool:
    return abs((actual - expected).total_seconds()) <= tolerance_s


async def test_routine_happy_path_reaches_closed() -> None:
    async with harness() as h:
        rid = await h.start(make_input("The kitchen sink drain is clogged"))
        snap = await h.pending(rid, "vendor_response")
        assert (snap.severity, snap.category, snap.stage) == ("routine", "plumbing", "sourcing")
        await h.drive_to_scheduled(rid)
        await h.complete(rid)
        await h.verify(rid, resolved=True)
        assert await h.result(rid) == "closed"
        kinds = h.fakes.kinds()
        for kind in (
            "request_received",
            "vendor_offer",
            "slot_prompt",
            "booking",
            "verification",
            "closed",
        ):
            assert kind in kinds, kind
        booking = [x for _, x in h.fakes.messages("booking")]
        vendor_msg = next(x for x in booking if x.recipient != "+15555550142")
        assert "Test Tenant" in vendor_msg.body  # tenant identity only after acceptance
        offer_msg = h.fakes.messages("vendor_offer")[0][1]
        assert "Test Tenant" not in offer_msg.body
        assert "+15555550142" not in offer_msg.body
        assert {d.kind for d in h.fakes.decisions} == {"completion", "verification"}
        assert h.fakes.projections[-1].stage == "closed"
        assert h.fakes.projections[-1].closed_at is not None
        await _capture(h, rid)


async def test_emergency_pages_each_chain_step_at_its_offset_until_acknowledged() -> None:
    async with harness() as h:
        rid = await h.start(make_input("I smell gas in the kitchen", hint=None))
        snap = await h.pending(rid, "emergency_ack")
        assert (snap.severity, snap.category) == ("emergency", "gas")
        start = snap.pending[0].since
        guidance = h.fakes.messages("emergency_guidance")
        assert len(guidance) == 1
        assert guidance[0][1].urgent
        await h.skip(timedelta(minutes=10, seconds=5))
        await h.until(
            rid,
            lambda s: sum(e.kind == "paged" for e in s.timeline) == 2,
            "page 2",
        )
        await h.skip(timedelta(minutes=20, seconds=5))
        snap = await h.until(
            rid, lambda s: "emergency_chain_exhausted" in s.flags, "chain exhausted"
        )
        pages = [(at, x) for at, x in h.fakes.messages("emergency_page") if x.channel == "page"]
        assert [x.recipient for _, x in pages] == ["on-call-primary", "on-call-secondary"]
        sms_steps = [x.step for _, x in h.fakes.messages("emergency_page") if x.channel == "sms"]
        assert sms_steps == ["emergency.0", "emergency.1", "emergency.2"]
        at = {x.step: t for t, x in h.fakes.messages("emergency_page")}
        assert _close_to(at["emergency.0"], start)
        assert _close_to(at["emergency.1"], start + timedelta(minutes=10))
        assert _close_to(at["emergency.2"], start + timedelta(minutes=30))
        assert all(x.page_dedup_key for _, x in pages)
        result = await h.gateway.acknowledge_emergency(
            rid, EmergencyAck("ack-1", ON_CALL, "on my way")
        )
        assert result.accepted
        snap = await h.pending(rid, "vendor_response")
        offer = h.current_offer(rid)
        assert offer.expires_at - offer.offered_at == timedelta(
            minutes=15
        )  # wall clock, not business
        ack = [d for d in h.fakes.decisions if d.kind == "emergency_ack"]
        assert len(ack) == 1
        assert ack[0].actor.id == "oc-1"
        assert ack[0].amount_cents == 150_000
        # Every pager contact that was paged is told the emergency is owned.
        acks = [x for _, x in h.fakes.messages("emergency_page_acknowledge")]
        assert [(x.recipient, x.channel, x.page_action) for x in acks] == [
            ("on-call-primary", "page", "acknowledge"),
            ("on-call-secondary", "page", "acknowledge"),
        ]
        assert {x.page_dedup_key for x in acks} == {x.page_dedup_key for _, x in pages}
        await _capture(h, rid)


async def test_acknowledgement_stops_escalation_and_rejects_viewers() -> None:
    async with harness() as h:
        rid = await h.start(make_input("There is a gas leak by the stove", hint=None))
        await h.pending(rid, "emergency_ack")
        viewer = ActorRef("operator", "v-1", "Vic Viewer", ["viewer"])
        denied = await h.gateway.acknowledge_emergency(rid, EmergencyAck("ack-0", viewer))
        assert not denied.accepted
        assert "role" in denied.message
        assert (
            await h.gateway.acknowledge_emergency(rid, EmergencyAck("ack-1", OPERATOR))
        ).accepted
        await h.pending(rid, "vendor_response")
        await h.skip(timedelta(hours=2))
        assert [x.step for _, x in h.fakes.messages("emergency_page") if x.channel == "sms"] == [
            "emergency.0"
        ]


async def _approval_harness_start(h: Harness) -> str:
    rid = await h.start(make_input("Mice droppings in the pantry", hint="pest"))
    await h.pending(rid, "approval")
    return rid


async def test_approval_reminders_then_approve() -> None:
    async with harness() as h:
        rid = await _approval_harness_start(h)
        snap = await h.snap(rid)
        assert snap.stage == "awaiting_approval"
        requested = h.fakes.messages("approval_request")
        assert [x.recipient for _, x in requested] == ["+15555550103"]  # property-manager sms
        t0 = requested[0][0]
        await h.skip(timedelta(hours=2, seconds=5))
        await h.until(
            rid, lambda s: any(e.kind == "approval_reminder" for e in s.timeline), "reminder 1"
        )
        await h.skip(timedelta(hours=2, seconds=5))
        await h.until(
            rid, lambda s: sum(e.kind == "approval_reminder" for e in s.timeline) == 2, "reminder 2"
        )
        reminders = h.fakes.messages("approval_reminder")
        assert [x.attempt for _, x in reminders] == [1, 2]
        assert _close_to(reminders[0][0], t0 + timedelta(hours=2))
        assert (await h.snap(rid)).stage == "awaiting_approval"  # never auto-approved
        result = await h.gateway.decide_approval(
            rid, ApprovalDecision("appr-1", True, APPROVER, "ok", approved_amount_cents=30_000)
        )
        assert result.accepted
        await h.pending(rid, "vendor_response")
        decision = [d for d in h.fakes.decisions if d.kind == "approval"]
        assert len(decision) == 1
        assert (decision[0].actor.id, decision[0].outcome, decision[0].amount_cents) == (
            "ap-1",
            "approved",
            30_000,
        )
        # Retrying the same command id returns the stored result and records nothing new.
        again = await h.gateway.decide_approval(
            rid, ApprovalDecision("appr-1", True, APPROVER, "ok", approved_amount_cents=30_000)
        )
        assert again.accepted
        assert len([d for d in h.fakes.decisions if d.kind == "approval"]) == 1
        await _capture(h, rid)


async def test_approval_validator_enforces_roles_and_limits_then_reject() -> None:
    async with harness() as h:
        rid = await _approval_harness_start(h)
        unauthorised = await h.gateway.decide_approval(
            rid, ApprovalDecision("a-op", True, OPERATOR)
        )
        assert not unauthorised.accepted
        assert "approver" in unauthorised.message
        assert unauthorised.stage == "awaiting_approval"
        over_limit = await h.gateway.decide_approval(
            rid, ApprovalDecision("a-big", True, APPROVER, approved_amount_cents=300_000)
        )
        assert not over_limit.accepted
        assert "limit" in over_limit.message
        admin = ActorRef("operator", "ad-1", "Ada Admin", ["admin"])
        assert not (
            await h.gateway.acknowledge_emergency(rid, EmergencyAck("wrong-stage", ON_CALL))
        ).accepted
        rejected = await h.gateway.decide_approval(
            rid, ApprovalDecision("a-no", False, admin, "not covered")
        )
        assert rejected.accepted
        assert await h.result(rid) == "rejected"
        assert "rejected" in h.fakes.kinds()
        assert [d.command_id for d in h.fakes.decisions] == ["a-no"]
        cancel_pms = [p for p in h.fakes.pms if getattr(p, "status", None) == "cancelled"]
        assert len(cancel_pms) == 1


async def test_vendor_decline_falls_through_to_next_vendor() -> None:
    async with harness() as h:
        rid = await h.start(make_input("Toilet keeps running"))
        await h.respond(rid, accept=False)
        await h.until(
            rid, lambda s: len(h.fakes.offers_for(rid)) == 2 and bool(s.pending), "second offer"
        )
        assert [o.vendor_ref for o in h.fakes.offers_for(rid)] == [
            "pms:vendor:2001",
            "pms:vendor:2002",
        ]
        first = RecordingActivities.offer_id(h.fakes.offers_for(rid)[0])
        assert h.fakes.offer_status[first] == "declined"
        await h.respond(rid, accept=True, windows=[1, 2])
        snap = await h.pending(rid, "tenant_slot")
        assert snap.vendor_ref == "pms:vendor:2002"
        slot_prompt = [p for p in h.fakes.prompts if p.kind == "slot_selection"][-1]
        assert len(slot_prompt.options) == 2  # only the windows the vendor can do


async def test_all_vendors_time_out_then_manual_assignment() -> None:
    async with harness() as h:
        rid = await h.start(make_input("Shower drain is slow"))
        for expected in ("pms:vendor:2001", "pms:vendor:2002", "pms:vendor:2003"):
            snap = await h.pending(rid, "vendor_response")
            assert snap.pending[0].detail == expected
            deadline = snap.pending[0].deadline
            assert deadline is not None
            await h.skip_until(deadline)
        snap = await h.pending(rid, "manual_assignment")
        assert snap.stage == "awaiting_manual_assignment"
        assert "needs_manual_assignment" in snap.flags
        assert all(status == "expired" for status in h.fakes.offer_status.values())
        assert "operator_attention" in h.fakes.kinds()
        too_expensive = await h.gateway.assign_vendor(
            rid, AssignVendorCommand("as-0", OPERATOR, "pms:vendor:2009", quote_cents=900_000)
        )
        assert not too_expensive.accepted
        assert "approval" in too_expensive.message
        now = await h.now()
        window = TimeWindow(now + timedelta(days=1), now + timedelta(days=1, hours=3))
        result = await h.gateway.assign_vendor(
            rid,
            AssignVendorCommand(
                "as-1", OPERATOR, "pms:vendor:2009", window=window, quote_cents=20_000
            ),
        )
        assert result.accepted
        snap = await h.stage(rid, "scheduled")
        assert snap.vendor_ref == "pms:vendor:2009"
        assert snap.schedule == window
        assert [d.kind for d in h.fakes.decisions] == ["vendor_assignment"]
        await _capture(h, rid)


async def test_offer_timeout_counts_business_hours_across_a_weekend() -> None:
    policy = example_policy()
    hours = policy.business_hours.model_copy(update={"holidays": []})
    policy = policy.model_copy(update={"business_hours": hours})
    async with harness(policy) as h:
        tz = policy.timezone_for(None)
        now = (await h.now()).astimezone(tz)
        days_to_friday = (4 - now.weekday()) % 7 or 7
        friday_4pm = (now + timedelta(days=days_to_friday)).replace(
            hour=16, minute=0, second=0, microsecond=0
        )
        await h.skip_until(friday_4pm.astimezone(UTC))
        rid = await h.start(make_input("Bathroom faucet drips"))
        snap = await h.pending(rid, "vendor_response")
        deadline = snap.pending[0].deadline
        assert deadline is not None
        # Friday closes 17:00 (1h used); Saturday 09:00-13:00 supplies the second hour.
        local = deadline.astimezone(tz)
        assert (local.weekday(), local.hour) == (5, 10), local
        await h.skip(timedelta(hours=12))  # Saturday early morning: still open
        snap = await h.snap(rid)
        assert snap.pending[0].detail == "pms:vendor:2001"
        await h.skip_until(deadline)
        snap = await h.until(
            rid,
            lambda s: bool(s.pending) and s.pending[0].detail == "pms:vendor:2002",
            "next vendor",
        )
        second = snap.pending[0].deadline
        assert second is not None
        # Offered Saturday 10:00 -> 13:00 close (2h available) -> deadline Saturday 12:00.
        assert second.astimezone(tz).hour == 12


async def test_tenant_slot_reminder_then_timeout_escalation() -> None:
    async with harness() as h:
        rid = await h.start(make_input("Garbage disposal jammed", hint="appliance"))
        await h.respond(rid, windows=[0, 1, 2])
        snap = await h.pending(rid, "tenant_slot")
        issued = snap.pending[0].since
        await h.skip(timedelta(hours=4, seconds=5))
        await h.until(rid, lambda s: any(e.kind == "slot_reminder" for e in s.timeline), "reminder")
        assert _close_to(h.fakes.messages("slot_reminder")[0][0], issued + timedelta(hours=4))
        await h.skip(timedelta(hours=20, seconds=5))
        snap = await h.until(rid, lambda s: "tenant_unresponsive" in s.flags, "escalation")
        assert snap.stage == "scheduling"
        escalations = h.fakes.messages("operator_attention")
        assert len(escalations) == 1
        assert _close_to(escalations[0][0], issued + timedelta(days=1))
        await h.select_slot(rid, 1)  # a late answer still books the visit
        await h.stage(rid, "scheduled")


async def test_reschedule_reoffers_windows_and_appointment_reminders_fire() -> None:
    async with harness() as h:
        rid = await h.start(make_input("Bedroom outlet dead", hint="electrical"))
        await h.respond(rid, windows=[0, 1, 2])
        await h.select_slot(rid, 0)
        snap = await h.stage(rid, "scheduled")
        assert snap.schedule is not None
        bad = await h.gateway.reschedule(rid, RescheduleCommand("rs-0", APPROVER, "tenant asked"))
        assert not bad.accepted
        ok = await h.gateway.reschedule(rid, RescheduleCommand("rs-1", OPERATOR, "tenant asked"))
        assert ok.accepted
        snap = await h.pending(rid, "tenant_slot")
        assert snap.schedule is None
        assert {"reschedule"} <= set(h.fakes.kinds())
        await h.select_slot(rid, 1)
        snap = await h.stage(rid, "scheduled")
        assert snap.schedule is not None
        await h.skip_until(snap.schedule.end)
        await h.until(rid, lambda s: "completion_check" in h.fakes.kinds(), "completion check")
        reminders = h.fakes.messages("appointment_reminder")
        assert reminders, "appointment reminders were sent before the visit"
        assert all(t < snap.schedule.start for t, _ in reminders)
        assert [d.kind for d in h.fakes.decisions] == ["reschedule"]


async def test_verification_no_resources_with_same_vendor_first_then_timeout_closes() -> None:
    async with harness() as h:
        rid = await h.start(make_input("Tub faucet leaks at the handle"))
        await h.respond(rid, accept=False)
        await h.respond(rid)  # vendor 2002 takes the job
        await h.select_slot(rid)
        await h.complete(rid)
        await h.verify(rid, resolved=False)
        snap = await h.pending(rid, "vendor_response")
        assert "reopened" in snap.flags
        round2 = h.fakes.offers_for(rid)[-1]
        assert (round2.round, round2.vendor_ref) == (2, "pms:vendor:2002")
        await h.respond(rid)
        await h.select_slot(rid)
        await h.complete(rid)
        snap = await h.pending(rid, "verification")
        deadline = snap.pending[0].deadline
        assert deadline is not None
        await h.skip_until(deadline)
        assert await h.result(rid) == "closed"
        final = await h.snap(rid)
        assert "verification_timeout" in final.flags
        outcomes = [(d.kind, d.outcome) for d in h.fakes.decisions if d.kind == "verification"]
        assert outcomes == [("verification", "not_resolved")]
        await _capture(h, rid)


async def test_verification_timeout_escalates_when_policy_says_so() -> None:
    policy = example_policy()
    policy = policy.model_copy(
        update={"verification": policy.verification.model_copy(update={"on_timeout": "escalate"})}
    )
    async with harness(policy) as h:
        rid = await h.start(make_input("Sink sprayer broken"))
        await h.drive_to_scheduled(rid)
        await h.complete(rid)
        snap = await h.pending(rid, "verification")
        assert snap.pending[0].deadline is not None
        await h.skip_until(snap.pending[0].deadline)
        snap = await h.until(rid, lambda s: "verification_timeout" in s.flags, "timeout")
        assert snap.stage == "awaiting_verification"
        assert "operator_attention" in h.fakes.kinds()
        await h.verify(rid, resolved=True)
        assert await h.result(rid) == "closed"


async def _cancel_and_check(h: Harness, rid: str) -> None:
    result = await h.gateway.cancel(rid, CancelCommand("cx-1", OPERATOR, "tenant moved out"))
    assert result.accepted
    assert result.stage == "cancelled"
    assert await h.result(rid) == "cancelled"
    again = await h.gateway.cancel(rid, CancelCommand("cx-1", OPERATOR, "tenant moved out"))
    assert again.accepted  # same command id: same answer
    other = await h.gateway.cancel(rid, CancelCommand("cx-2", OPERATOR, "again"))
    assert not other.accepted
    assert [d.kind for d in h.fakes.decisions if d.kind == "cancellation"] == ["cancellation"]
    assert len(h.fakes.messages("cancelled")) == 1
    assert sum(1 for w in h.fakes.withdrawals if w.reason == "cancelled") == 1


async def test_cancel_while_awaiting_emergency_ack() -> None:
    async with harness() as h:
        rid = await h.start(make_input("Carbon monoxide alarm going off", hint=None))
        await h.pending(rid, "emergency_ack")
        await _cancel_and_check(h, rid)
        await h.skip(timedelta(hours=1))
        assert len([x for _, x in h.fakes.messages("emergency_page") if x.channel == "sms"]) == 1
        # The page is closed with the request, so the paging system stops escalating.
        (trigger,) = [x for _, x in h.fakes.messages("emergency_page") if x.channel == "page"]
        resolves = [x for _, x in h.fakes.messages("emergency_page_resolve")]
        assert [(x.recipient, x.page_action) for x in resolves] == [("on-call-primary", "resolve")]
        assert resolves[0].page_dedup_key == trigger.page_dedup_key


async def test_cancel_during_approval_cancels_pms_service_request_once() -> None:
    async with harness() as h:
        rid = await _approval_harness_start(h)
        await _cancel_and_check(h, rid)
        cancels = [p for p in h.fakes.pms if getattr(p, "status", None) == "cancelled"]
        assert [(c.target, c.ref) for c in cancels] == [("service_request", "pms:task:1")]


async def test_cancel_during_sourcing_withdraws_open_offer() -> None:
    async with harness() as h:
        rid = await h.start(make_input("Washing machine will not drain", hint="appliance"))
        await h.pending(rid, "vendor_response")
        await _cancel_and_check(h, rid)
        assert list(h.fakes.offer_status.values()) == ["withdrawn"]
        assert len(h.fakes.messages("offer_withdrawn")) == 1


async def test_cancel_when_scheduled_compensates_vendor_and_pms_in_reverse_order() -> None:
    async with harness() as h:
        rid = await h.start(make_input("Dishwasher leaves water", hint="appliance"))
        await h.drive_to_scheduled(rid)
        await _cancel_and_check(h, rid)
        assert len(h.fakes.messages("vendor_cancelled")) == 1
        cancels = [
            (p.target, p.ref) for p in h.fakes.pms if getattr(p, "status", None) == "cancelled"
        ]
        assert [t for t, _ in cancels] == ["work_order", "service_request"]
        await _capture(h, rid)


async def test_duplicate_report_is_merged_into_open_request() -> None:
    async with harness() as h:
        original = await h.start(make_input("Kitchen sink clogged again"))
        await h.pending(original, "vendor_response")
        h.fakes.duplicate = DuplicateFound(original, workflow_id_for(original))
        dup = await h.start(make_input("Sink in kitchen not draining"))
        assert await h.result(dup) == "merged"
        snap = await h.snap(dup)
        assert snap.duplicate_of == original
        assert "merged" in h.fakes.kinds()
        merged_into = await h.until(
            original,
            lambda s: any(e.kind == "tenant_message" for e in s.timeline),
            "merged message",
        )
        assert sum(e.kind == "tenant_message" for e in merged_into.timeline) == 1


async def test_duplicate_signal_ids_are_ignored() -> None:
    async with harness() as h:
        rid = await h.start(make_input("Hallway closet door off its track", hint="other"))
        await h.pending(rid, "vendor_response")
        msg = TenantMessage("m-1", "also the door squeaks", "sms", await h.now())
        await h.gateway.tenant_message(rid, msg)
        await h.gateway.tenant_message(rid, msg)
        spec = h.current_offer(rid)
        response = ContractorResponse(
            "r-1", RecordingActivities.offer_id(spec), spec.vendor_ref, False, await h.now()
        )
        await h.gateway.contractor_response(rid, response)
        await h.gateway.contractor_response(rid, response)
        await h.until(rid, lambda s: len(h.fakes.offers_for(rid)) == 2, "second offer")
        snap = await h.pending(rid, "vendor_response")
        assert sum(e.kind == "tenant_message" for e in snap.timeline) == 1
        assert sum(e.kind == "offer_declined" for e in snap.timeline) == 1
        assert snap.pending[0].detail == "pms:vendor:2602"  # skipped exactly one vendor


async def test_further_emergency_message_after_acknowledgement_reaches_on_call() -> None:
    """The emergency is owned (acknowledged); the resident then writes that it is getting
    worse. The chain is not restarted, but the on-call contact hears about it at once."""
    async with harness() as h:
        rid = await h.start(make_input("I smell gas in the kitchen", hint=None))
        await h.pending(rid, "emergency_ack")
        result = await h.gateway.acknowledge_emergency(rid, EmergencyAck("ack-1", ON_CALL))
        assert result.accepted
        await h.pending(rid, "vendor_response")
        before = len(h.fakes.messages("emergency_page"))
        await h.gateway.tenant_message(
            rid, TenantMessage("m-2", "the gas smell is much stronger now", "sms", await h.now())
        )
        snap = await h.until(
            rid,
            lambda s: any(e.kind == "emergency_follow_up" for e in s.timeline),
            "follow-up notice",
        )
        assert snap.stage == "sourcing"
        notices = h.fakes.messages("emergency_follow_up")
        assert [(x.channel, x.urgent) for _, x in notices] == [("sms", True)]
        assert "much stronger" in notices[0][1].body
        assert len(h.fakes.messages("emergency_page")) == before, "the chain did not restart"
        # The same message delivered twice is one notice.
        await h.gateway.tenant_message(
            rid, TenantMessage("m-2", "the gas smell is much stronger now", "sms", await h.now())
        )
        await h.skip(timedelta(seconds=5))
        assert len(h.fakes.messages("emergency_follow_up")) == 1


async def test_emergency_raised_by_a_later_message_escalates_until_acknowledged() -> None:
    async with harness() as h:
        rid = await h.start(make_input("Bathroom sink drains slowly"))
        await h.pending(rid, "vendor_response")
        offer = h.current_offer(rid)
        await h.gateway.tenant_message(
            rid, TenantMessage("m-9", "now there is water pouring everywhere", "sms", await h.now())
        )
        snap = await h.pending(rid, "emergency_ack")
        raised_at = snap.pending[0].since
        assert (snap.stage, snap.severity) == ("awaiting_emergency_ack", "emergency")
        assert "severity_raised_by_message" in snap.flags
        guidance = h.fakes.messages("emergency_guidance")
        assert [(x.recipient, x.urgent) for _, x in guidance] == [("+15555550142", True)]
        # Commands for the interrupted phase wait until a human owns the emergency.
        blocked = await h.gateway.assign_vendor(
            rid, AssignVendorCommand("as-1", OPERATOR, "pms:vendor:2009")
        )
        assert not blocked.accepted
        await h.skip(timedelta(minutes=10, seconds=5))
        await h.until(
            rid, lambda s: sum(e.kind == "paged" for e in s.timeline) == 2, "second chain step"
        )
        pages = [x for _, x in h.fakes.messages("emergency_page") if x.channel == "page"]
        assert [x.recipient for x in pages] == ["on-call-primary", "on-call-secondary"]
        assert "water pouring everywhere" in pages[0].body
        at = {x.step: t for t, x in h.fakes.messages("emergency_page") if x.channel == "sms"}
        assert _close_to(at["emergency.0"], raised_at)
        assert _close_to(at["emergency.1"], raised_at + timedelta(minutes=10))
        acked_at = await h.now()
        result = await h.gateway.acknowledge_emergency(rid, EmergencyAck("ack-1", ON_CALL))
        assert result.accepted
        # Sourcing resumes with the same open offer, now on the emergency response timeout.
        snap = await h.pending(rid, "vendor_response")
        assert snap.stage == "sourcing"
        assert snap.pending[0].detail == offer.vendor_ref
        assert len(h.fakes.offers_for(rid)) == 1
        deadline = snap.pending[0].deadline
        assert deadline is not None
        assert _close_to(deadline, acked_at + timedelta(minutes=15))
        await h.skip(timedelta(minutes=30))
        sms_pages = [x for _, x in h.fakes.messages("emergency_page") if x.channel == "sms"]
        assert len(sms_pages) == 2  # acknowledgement stopped the chain
        acks = [d for d in h.fakes.decisions if d.kind == "emergency_ack"]
        assert [(d.actor.id, d.amount_cents) for d in acks] == [("oc-1", 150_000)]
        await _capture(h, rid)


async def test_sla_breaches_walk_the_escalation_chain_until_each_target_is_met() -> None:
    async with harness() as h:
        # water-leak rule: urgent -> acknowledge within 2h, schedule within 24h.
        rid = await h.start(make_input("Water dripping from the bathroom ceiling", hint=None))
        snap = await h.pending(rid, "vendor_response")
        assert snap.severity == "urgent"
        reported = snap.timeline[0].at

        def sla(step: str) -> list[tuple[datetime, str]]:
            sent = h.fakes.messages("sla_escalation")
            return [(t, x.recipient) for t, x in sent if x.step == step]

        await h.skip(timedelta(hours=2, seconds=5))
        snap = await h.until(rid, lambda s: "sla_acknowledge_breached" in s.flags, "ack breach")
        assert "sla_schedule_breached" not in snap.flags
        [(t, to)] = sla("sla.acknowledge.r1.0")
        assert to == "+15555550103"  # property-manager
        assert _close_to(t, reported + timedelta(hours=2))
        await h.respond(rid)  # a vendor takes the job: acknowledged, late
        await h.pending(rid, "tenant_slot")
        await h.skip(timedelta(hours=4, seconds=5))
        snap = await h.until(
            rid, lambda s: any(e.kind == "sla_met_late" for e in s.timeline), "met late"
        )
        assert sla("sla.acknowledge.r1.1") == []  # met before the second step was due
        await h.skip_until(reported + timedelta(hours=24))
        await h.until(rid, lambda s: "sla_schedule_breached" in s.flags, "schedule breach")
        [(t, to)] = sla("sla.schedule.r1.0")
        assert (to, _close_to(t, reported + timedelta(hours=24))) == ("+15555550103", True)
        await h.skip(timedelta(hours=4, seconds=5))
        await h.until(rid, lambda s: bool(sla("sla.schedule.r1.1")), "second escalation step")
        [(t, to)] = sla("sla.schedule.r1.1")
        assert to == "+15555550102"  # on-call-secondary, 4h after the breach
        assert _close_to(t, reported + timedelta(hours=28))
        sent = h.fakes.messages("sla_escalation")
        assert all(x.urgent and x.channel == "sms" for _, x in sent)  # urgent: no pager
        await h.select_slot(rid)
        await h.stage(rid, "scheduled")
        await h.skip(timedelta(days=2))
        assert len(h.fakes.messages("sla_escalation")) == 3  # nothing after both were met
        final = await h.snap(rid)
        assert {"sla_acknowledge_breached", "sla_schedule_breached"} <= set(final.flags)
        assert h.fakes.projections[-1].flags == final.flags
        await _capture(h, rid)


async def test_sla_clock_runs_from_the_report_not_from_workflow_start() -> None:
    async with harness() as h:
        now = await h.now()
        rid = await h.start(
            make_input(
                "Water dripping from the bathroom ceiling",
                hint=None,
                reported_at=now - timedelta(hours=3),
            )
        )
        await h.until(rid, lambda s: "sla_acknowledge_breached" in s.flags, "breach")
        [(t, x)] = h.fakes.messages("sla_escalation")
        assert x.step == "sla.acknowledge.r1.0"
        assert _close_to(t, now, tolerance_s=10)


async def test_severity_raise_retargets_open_sla_clocks() -> None:
    async with harness() as h:
        rid = await h.start(make_input("Kitchen faucet handle is loose"))
        await h.pending(rid, "vendor_response")
        raised = await h.now()
        await h.gateway.tenant_message(
            rid, TenantMessage("m-1", "now it is dripping under the sink", "sms", raised)
        )
        await h.until(rid, lambda s: s.severity == "urgent", "raised to urgent")
        # Routine allows a day to acknowledge; urgent allows 2h from the raise.
        await h.skip(timedelta(hours=2, seconds=5))
        await h.until(rid, lambda s: "sla_acknowledge_breached" in s.flags, "breach")
        [(t, _)] = h.fakes.messages("sla_escalation")
        assert _close_to(t, raised + timedelta(hours=2), tolerance_s=10)


async def test_continue_as_new_preserves_state() -> None:
    async with harness() as h:
        rid = await h.start(
            make_input(
                "Laundry sink backs up", carried_state={"settings": {"continue_as_new_after": 20}}
            )
        )
        first_run = (await h.handles[rid].describe()).run_id
        await h.respond(rid, accept=False)
        await h.respond(rid)
        await h.select_slot(rid)
        snap = await h.stage(rid, "scheduled")
        second_run = (await h.handles[rid].describe()).run_id
        assert second_run != first_run
        assert snap.vendor_ref == "pms:vendor:2002"
        ids = [e.entry_id for e in snap.timeline]
        assert ids == sorted(ids)
        assert len(ids) == len(set(ids))
        assert ids[0].endswith(".reported")
        # A command applied before continue-as-new is still deduplicated afterwards.
        await h.complete(rid)
        await h.verify(rid, resolved=True)
        handle = h.env.client.get_workflow_handle(h.handles[rid].id)
        assert await handle.result() == "closed"
        loads = [c for c in h.fakes.calls if c[0] == "maintenance.load_policy"]
        assert len(loads) >= 2  # each run reloads its pinned policy
        assert [d.kind for d in h.fakes.decisions] == ["completion", "verification"]
        await _capture(h, rid)


async def test_cancel_accepted_while_continue_as_new_waits_for_handlers_is_applied() -> None:
    """The run loop waits for in-flight Update handlers before continuing as new; the cancel
    handler waits for the run loop to reach a terminal stage. A cancel accepted in that
    window must still be applied (it used to wedge the run for good)."""
    async with harness() as h:
        rid = await h.start(
            make_input(
                "Utility sink drips", carried_state={"settings": {"continue_as_new_after": 20}}
            )
        )
        await h.drive_to_scheduled(rid)
        handle = h.handles[rid]
        release = asyncio.Event()
        h.fakes.held_decisions["rs-1"] = release
        reschedule = await handle.start_update(
            UPDATE_RESCHEDULE,
            RescheduleCommand("rs-1", OPERATOR, "tenant asked"),
            id="rs-1",
            result_type=CommandResult,
            wait_for_stage=WorkflowUpdateStage.ACCEPTED,
        )
        # The reschedule is applied by the run loop, which then crosses the history threshold
        # and waits for handlers while rs-1 is still recording its decision.
        await h.until(rid, lambda s: any(e.kind == "rescheduled" for e in s.timeline), "applied")
        cancel = await handle.start_update(
            UPDATE_CANCEL,
            CancelCommand("cx-1", OPERATOR, "tenant moved out"),
            id="cx-1",
            result_type=CommandResult,
            wait_for_stage=WorkflowUpdateStage.ACCEPTED,
        )
        release.set()
        cancelled = await asyncio.wait_for(cancel.result(), timeout=20)
        assert (cancelled.accepted, cancelled.stage) == (True, "cancelled")
        assert (await asyncio.wait_for(reschedule.result(), timeout=20)).accepted
        assert await asyncio.wait_for(h.result(rid), timeout=20) == "cancelled"
        assert sorted(d.kind for d in h.fakes.decisions) == ["cancellation", "reschedule"]
        assert len(h.fakes.messages("cancelled")) == 1
        assert len(h.fakes.messages("vendor_cancelled")) == 1


@pytest.mark.parametrize(
    ("description", "hint", "opinion", "expected"),
    [
        ("Kitchen drawer sticks", "other", ("other", "emergency"), "emergency"),
        ("I smell gas near the boiler", None, ("other", "routine"), "emergency"),
        ("Hall light flickers", "electrical", ("electrical", "urgent"), "urgent"),
    ],
)
async def test_classifier_can_raise_but_never_lower(
    description: str, hint: str | None, opinion: tuple[str, str], expected: str
) -> None:
    result = ClassifyResult(opinion[0], opinion[1], "test rationale", "test-model")
    async with harness(classification=result) as h:
        rid = await h.start(make_input(description, hint=hint))
        snap = await h.until(rid, lambda s: s.stage not in ("intake", "triage"), "triage done")
        assert snap.severity == expected
        if expected == "emergency" and opinion[1] == "routine":
            assert snap.category == "gas"


async def test_classifier_failure_leaves_deterministic_triage() -> None:
    async with harness(classifier_error=True) as h:
        rid = await h.start(make_input("Fridge is warm", hint="appliance"))
        snap = await h.pending(rid, "vendor_response")
        assert (snap.severity, snap.category) == ("routine", "appliance")
        assert "classifier_unavailable" in snap.flags


async def test_precheck_from_the_channel_is_kept_and_guidance_not_repeated() -> None:
    async with harness() as h:
        precheck = SafetyPrecheck(
            "emergency", "fire_smoke", ["fire-smoke"], "fire", ["voice", "sms"]
        )
        rid = await h.start(
            make_input("caller described a burning electrical outlet", hint=None, precheck=precheck)
        )
        snap = await h.pending(rid, "emergency_ack")
        # No rule matches the transcript wording; the channel's precheck is authoritative.
        assert (snap.severity, snap.category) == ("emergency", "fire_smoke")
        assert h.fakes.messages("emergency_guidance") == []


async def test_recorded_histories_replay_deterministically() -> None:
    assert HISTORIES, "earlier scenarios capture histories"
    replayer = Replayer(workflows=[MaintenanceRequestWorkflow], workflow_runner=workflow_runner())
    for history in HISTORIES:
        result = await replayer.replay_workflow(history)
        assert result.replay_failure is None, history.workflow_id
