from __future__ import annotations

import json
import uuid
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any, cast

import pytest

from relay.agent.tools import (
    MAX_REPORT_SUCCESSORS,
    TOOLS,
    AgentToolExecutor,
    ToolDependencies,
    request_id_for,
    sanitize_callback_note,
    successor_request_id,
)
from relay.conversations.escalation import safety_request_id
from relay.conversations.events import (
    IdentityResolved,
    MessageReceived,
    NewEvent,
    RequestLinked,
    SafetyDetected,
)
from relay.conversations.protocols import RequestSummary
from relay.dialogue.types import JsonValue, ToolCall, ToolContext, ToolEffect
from relay.domain.enums import Channel, IssueCategory, RequestStage, Severity
from relay.domain.ids import derive_key
from relay.domain.refs import Actor
from relay.policy.store import PolicyVersion
from relay.storage.db import Database
from relay.workflows.contracts import RequestSnapshot, TimeWindow
from tests.agent.fakes import (
    FakeConversationStore,
    FakeIdentityResolver,
    FakeReadModel,
    FakeWorkflowGateway,
    FixedClock,
    ambiguous,
    occupancy,
    party,
    policy_version,
    resolved,
    slot_prompt,
)

PORTFOLIO = uuid.UUID("018f0000-0000-7000-8000-000000000001")
NOW = datetime(2027, 1, 15, 15, 0, tzinfo=UTC)
PHONE = "+15555550142"
UNUSED_DB = cast(Database, None)  # only request_human_callback touches the database


class Harness:
    def __init__(self, resolution_by_address: dict[str, Any] | None = None) -> None:
        self.store = FakeConversationStore()
        self.identity = FakeIdentityResolver(resolution_by_address or {})
        self.gateway = FakeWorkflowGateway()
        self.reads = FakeReadModel()
        self.record = self.store.open(PORTFOLIO, PHONE)
        self.db: Database = UNUSED_DB

    async def _policy(self, portfolio_id: uuid.UUID) -> PolicyVersion:
        return policy_version(portfolio_id)

    def executor(self) -> AgentToolExecutor:
        return AgentToolExecutor(
            ToolDependencies(
                database=self.db,
                gateway=self.gateway,
                identity=self.identity,
                conversations=self.store,
                policy=self._policy,
                requests=self.reads,
                prompts=self.reads,
                clock=FixedClock(NOW),
            )
        )

    def ctx(
        self,
        name: str,
        args: dict[str, JsonValue],
        channel: Channel = Channel.SMS,
        turn_id: str = "turn-1",
    ) -> ToolContext:
        return ToolContext(
            portfolio_id=str(PORTFOLIO),
            conversation_id=str(self.record.id),
            channel=channel,
            turn_id=turn_id,
            party_id=None,
            idempotency_key=derive_key(f"tool.{name}", str(self.record.id), args),
        )

    async def call(
        self,
        name: str,
        args: dict[str, JsonValue],
        *,
        channel: Channel = Channel.SMS,
        turn_id: str = "turn-1",
        executor: AgentToolExecutor | None = None,
    ) -> Any:
        executor = executor or self.executor()
        return await executor.execute(
            ToolCall(f"call-{name}", name, args), self.ctx(name, args, channel, turn_id)
        )


TENANT = party(PORTFOLIO, "Avery Example", occupancy("4B"))
TWO_UNITS = party(PORTFOLIO, "Jordan Example", occupancy("4B"), occupancy("7C"))

GAS: dict[str, JsonValue] = {
    "description": "I smell gas near the stove",
    "confirmed_with_caller": True,
}
LEAK: dict[str, JsonValue] = {
    "description": "Kitchen faucet keeps dripping",
    "confirmed_with_caller": True,
    "category_hint": "plumbing",
    "permission_to_enter": True,
    "availability_notes": "weekday mornings",
}


# --- specs ----------------------------------------------------------------------------------------


def test_specs_mark_effects_and_timeouts() -> None:
    executor = Harness().executor()
    specs = {s.name: s for s in executor.specs(Channel.SMS)}
    assert set(specs) == {
        "lookup_open_requests",
        "get_request_status",
        "identify_unit",
        "report_issue",
        "add_issue_details",
        "choose_appointment_slot",
        "request_human_callback",
    }
    read_only = {n for n, s in specs.items() if s.effect is ToolEffect.READ_ONLY}
    assert read_only == {"lookup_open_requests", "get_request_status"}
    assert all(0 < s.timeout_s <= 15 for s in specs.values())
    assert executor.specs(Channel.VOICE) == executor.specs(Channel.SMS)
    assert executor.specs(Channel.SYSTEM) == ()


def test_schemas_are_self_contained_objects() -> None:
    for tool in TOOLS:
        schema = tool.spec.input_schema
        assert schema["type"] == "object"
        assert schema["additionalProperties"] is False
        text = json.dumps(schema)
        assert "$ref" not in text
        assert "$defs" not in text
    report = next(t.spec for t in TOOLS if t.spec.name == "report_issue")
    props = cast(dict[str, Any], report.input_schema["properties"])
    enum = json.dumps(props["category_hint"])
    assert all(c.value in enum for c in IssueCategory)
    assert set(cast(list[str], report.input_schema["required"])) == {
        "description",
        "confirmed_with_caller",
    }


# --- validation -----------------------------------------------------------------------------------


async def test_schema_errors_are_actionable_and_do_not_echo_input() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    result = await h.call("report_issue", {"description": "x", "secret": "4821"})
    assert result.is_error
    assert "description" in result.content
    assert "secret" in result.content
    assert "4821" not in result.content
    assert "call again" in result.content
    assert h.gateway.report_calls == []


async def test_wrong_types_are_rejected() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    result = await h.call("choose_appointment_slot", {"option_number": 0})
    assert result.is_error
    assert "option_number" in result.content
    result = await h.call("get_request_status", {"request_id": "not-a-uuid"})
    assert result.is_error
    assert "request_id" in result.content


async def test_unknown_tool() -> None:
    result = await Harness().call("open_garage", {})
    assert result.is_error
    assert result.data == {"reason": "unknown_tool"}


# --- report_issue ---------------------------------------------------------------------------------


async def test_report_issue_is_idempotent_on_the_key() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    first = await h.call("report_issue", LEAK)
    second = await h.call("report_issue", LEAK)
    key = h.ctx("report_issue", LEAK).idempotency_key
    expected = str(uuid.uuid5(uuid.NAMESPACE_URL, key))
    assert request_id_for(key) == expected
    assert first.data["request_id"] == second.data["request_id"] == expected
    assert first.data["started"] is True
    assert second.data["started"] is False
    assert "already recorded" in second.content
    assert len(h.gateway.started) == 1
    # Both attempts sent byte-identical starts, so the workflow id collapses them.
    assert h.gateway.report_calls[0] == h.gateway.report_calls[1]
    linked = h.store.of_kind(h.record.id, "request.linked")
    assert len(linked) == 1


def snapshot_of(request_id: str, stage: str, severity: str = "routine") -> RequestSnapshot:
    return RequestSnapshot(
        request_id=request_id,
        workflow_id=f"maintenance-request/{request_id}",
        stage=stage,
        severity=severity,
        category="plumbing",
        title="Faucet drip",
        policy_version=3,
    )


async def test_repeated_report_of_an_open_request_states_its_status() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    first = await h.call("report_issue", LEAK)
    rid = first.data["request_id"]
    h.gateway.snapshots[rid] = snapshot_of(rid, "scheduled")
    again = await h.call("report_issue", LEAK, turn_id="turn-2")
    assert again.data["request_id"] == rid
    assert again.data["started"] is False
    assert again.data["stage"] == "scheduled"
    assert "already recorded as open request" in again.content
    assert "emergency" not in again.content
    assert len(h.gateway.started) == 1


async def test_re_reporting_after_the_request_closed_opens_a_new_request() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    first = await h.call("report_issue", LEAK)
    closed = first.data["request_id"]
    h.gateway.snapshots[closed] = snapshot_of(closed, "closed")

    # Days later, same conversation, same words: a new occurrence of the problem.
    second = await h.call("report_issue", LEAK, turn_id="turn-9")
    key = h.ctx("report_issue", LEAK).idempotency_key
    successor = successor_request_id(key, closed)
    assert second.data["request_id"] == successor != closed
    assert second.data["started"] is True
    assert "already" not in second.content
    assert set(h.gateway.started) == {closed, successor}

    # A retry of that turn walks the same chain and lands on the same successor.
    retry = await h.call("report_issue", LEAK, turn_id="turn-9")
    assert retry.data["request_id"] == successor
    assert retry.data["started"] is False
    assert len(h.gateway.started) == 2
    linked = [e.payload for e in h.store.of_kind(h.record.id, "request.linked")]
    assert all(isinstance(p, RequestLinked) for p in linked)
    assert [(str(p.request_id), p.relation) for p in cast(list[RequestLinked], linked)] == [
        (closed, "created"),
        (successor, "created"),
    ]

    # Once the successor is closed too, the chain advances again.
    h.gateway.snapshots[successor] = snapshot_of(successor, "cancelled")
    third = await h.call("report_issue", LEAK, turn_id="turn-20")
    assert third.data["request_id"] == successor_request_id(key, successor)
    assert third.data["started"] is True


async def test_emergency_claim_is_only_made_for_a_request_this_call_started() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    first = await h.call("report_issue", GAS)
    assert "escalated to the on-call team" in first.content
    rid = first.data["request_id"]
    h.gateway.snapshots[rid] = snapshot_of(rid, "awaiting_emergency_ack", "emergency")
    again = await h.call("report_issue", GAS, turn_id="turn-2")
    # The live state is reported (here: the on-call team has it), not re-asserted from the
    # precheck of a report that started nothing.
    assert "automatically" not in again.content
    assert "status: escalated to the on-call team" in again.content
    assert "handled as an emergency" in again.content
    h.gateway.snapshots[rid] = snapshot_of(rid, "scheduling", "emergency")
    later = await h.call("report_issue", GAS, turn_id="turn-3")
    assert "escalated" not in later.content


async def test_emergency_report_lands_on_the_escalators_request() -> None:
    """The safety escalator already started the incident's request (and paged); the
    model's later report of the same gas leak adds its details to that request instead of
    starting a second emergency that would page the on-call chain again."""
    h = Harness({PHONE: resolved(TENANT)})
    escalated = str(safety_request_id(h.record.id, "gas-odor"))
    h.gateway.started[escalated] = cast(Any, None)  # started by the escalator
    h.gateway.snapshots[escalated] = snapshot_of(escalated, "awaiting_emergency_ack", "emergency")
    detailed = {**GAS, "location_detail": "kitchen, by the stove", "permission_to_enter": True}
    result = await h.call("report_issue", detailed, channel=Channel.VOICE)
    assert result.data["request_id"] == escalated
    assert result.data["started"] is False
    assert "handled as an emergency" in result.content
    assert list(h.gateway.started) == [escalated]
    ((target, message),) = h.gateway.messages
    assert target == escalated
    assert "kitchen, by the stove" in message.text
    assert "Permission to enter: yes" in message.text
    (linked,) = [e.payload for e in h.store.of_kind(h.record.id, "request.linked")]
    assert isinstance(linked, RequestLinked)
    assert (str(linked.request_id), linked.relation) == (escalated, "follow_up")
    # A retry of the same turn sends the same message id (the workflow deduplicates it).
    await h.call("report_issue", detailed, channel=Channel.VOICE)
    assert h.gateway.messages[1][1].message_id == message.message_id


async def test_emergency_report_first_owns_the_incident_the_escalator_then_follows() -> None:
    """In the other order the tool starts the incident's request, so the escalator's start
    under the same id is rejected as a duplicate and becomes a follow-up."""
    h = Harness({PHONE: resolved(TENANT)})
    result = await h.call("report_issue", GAS, channel=Channel.VOICE)
    assert result.data["request_id"] == str(safety_request_id(h.record.id, "gas-odor"))
    assert result.data["started"] is True
    assert "escalated to the on-call team automatically" in result.content


async def test_emergency_report_after_the_incident_ended_opens_the_next_one() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    first = str(safety_request_id(h.record.id, "gas-odor"))
    h.gateway.started[first] = cast(Any, None)
    h.gateway.snapshots[first] = snapshot_of(first, "closed", "emergency")
    result = await h.call("report_issue", GAS, channel=Channel.VOICE)
    assert result.data["request_id"] == str(safety_request_id(h.record.id, "gas-odor", 1))
    assert result.data["started"] is True
    assert h.gateway.messages == []


async def test_emergency_report_follows_a_merged_incident_to_its_surviving_request() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    first = str(safety_request_id(h.record.id, "gas-odor"))
    survivor = str(uuid.uuid4())
    h.gateway.started[first] = cast(Any, None)
    h.gateway.snapshots[first] = replace(
        snapshot_of(first, "merged", "emergency"), duplicate_of=survivor
    )
    h.gateway.snapshots[survivor] = snapshot_of(survivor, "scheduling", "emergency")
    result = await h.call("report_issue", GAS, channel=Channel.VOICE)
    assert result.data["request_id"] == survivor
    assert [t for t, _ in h.gateway.messages] == [survivor]
    assert len(h.gateway.started) == 1


async def test_report_successor_chain_is_bounded() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    key = h.ctx("report_issue", LEAK).idempotency_key
    rid = request_id_for(key)
    for _ in range(MAX_REPORT_SUCCESSORS):
        h.gateway.started[rid] = cast(Any, None)  # the id is taken; its input is irrelevant
        h.gateway.snapshots[rid] = snapshot_of(rid, "closed")
        rid = successor_request_id(key, rid)
    result = await h.call("report_issue", LEAK)
    assert result.is_error
    assert result.data == {"reason": "report_limit"}
    assert "request_human_callback" in result.content


async def test_report_issue_builds_the_workflow_input_from_identity_and_policy() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    await h.call("report_issue", LEAK)
    sent = h.gateway.report_calls[0]
    assert sent.portfolio_id == str(PORTFOLIO)
    assert sent.policy_version == 3
    assert sent.tenant_name == "Avery Example"
    assert (sent.unit_ref, sent.property_ref) == ("pms:unit:4B", "pms:property:100")
    assert sent.contact.phone == PHONE
    assert sent.contact.preferred == "sms"
    assert sent.tenant_party_id == str(TENANT.id)
    assert sent.conversation_id == str(h.record.id)
    assert sent.issue.description == LEAK["description"]
    assert sent.issue.category_hint == "plumbing"
    assert sent.issue.permission_to_enter is True
    assert sent.issue.reported_via == "sms"
    assert sent.issue.reported_at == NOW
    assert sent.safety_precheck is not None
    assert sent.safety_precheck.severity == "urgent"  # "dripping" matches the water-leak rule
    assert sent.safety_precheck.category == "water_leak"


async def test_report_issue_attaches_a_deterministic_safety_precheck() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    result = await h.call("report_issue", GAS, channel=Channel.VOICE)
    precheck = h.gateway.report_calls[0].safety_precheck
    assert precheck is not None
    assert (precheck.severity, precheck.category) == ("emergency", "gas")
    assert precheck.rule_ids == ["gas-odor"]
    assert precheck.guidance_key == "gas"
    assert precheck.guidance_delivered_via == []
    assert "emergency" in result.content

    unmatched = Harness({PHONE: resolved(TENANT)})
    await unmatched.call(
        "report_issue",
        {"description": "Closet door is off its track", "confirmed_with_caller": True},
    )
    floor = unmatched.gateway.report_calls[0].safety_precheck
    assert floor is not None
    assert (floor.severity, floor.category, floor.rule_ids) == ("routine", "other", [])


async def test_precheck_records_guidance_already_delivered_on_this_channel() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    await h.store.append(
        h.record.id,
        [
            NewEvent(
                event_id=uuid.uuid4(),
                channel=Channel.VOICE,
                actor=Actor.system("voice"),
                occurred_at=NOW,
                payload=SafetyDetected(
                    turn_id="t0",
                    severity=Severity.EMERGENCY,
                    category=IssueCategory.GAS,
                    rule_ids=["gas-odor"],
                    guidance_key="gas",
                    guidance_delivered=True,
                ),
            )
        ],
    )
    await h.call("report_issue", GAS, channel=Channel.VOICE)
    precheck = h.gateway.report_calls[0].safety_precheck
    assert precheck is not None
    assert precheck.guidance_delivered_via == ["voice"]


async def test_unauthenticated_email_sender_cannot_act_as_the_resident() -> None:
    """The thread's address came from an e-mail whose From was not authenticated: the
    tools do not resolve it to the resident who owns that address."""
    address = "avery@example.org"
    h = Harness({address: resolved(TENANT)})
    h.record = h.store.open(PORTFOLIO, address)
    await h.store.append(
        h.record.id,
        [
            NewEvent(
                event_id=uuid.uuid4(),
                channel=Channel.EMAIL,
                actor=Actor.system("inbox"),
                occurred_at=NOW,
                payload=MessageReceived(
                    inbound_message_id=uuid.uuid4(),
                    provider="sendgrid",
                    provider_message_id="<m1@mail.example.org>",
                    from_address=address,
                    body="Kitchen faucet keeps dripping",
                    sender_verified=False,
                    sender_auth="spf=fail dkim=none",
                ),
            )
        ],
    )
    result = await h.call("report_issue", LEAK, channel=Channel.EMAIL)
    assert result.is_error
    assert result.data == {"reason": "identity_unresolved"}
    assert h.gateway.started == {}


async def test_report_issue_refuses_unresolved_identity() -> None:
    h = Harness()  # caller unknown
    result = await h.call("report_issue", LEAK)
    assert result.is_error
    assert result.data == {"reason": "identity_unresolved"}
    assert "identify_unit" in result.content
    assert "request_human_callback" in result.content
    assert h.gateway.report_calls == []


async def test_report_issue_refuses_ambiguous_identity_until_narrowed() -> None:
    other = party(PORTFOLIO, "Sam Example", occupancy("9A"), phone=PHONE)
    h = Harness({PHONE: ambiguous(TENANT, other)})
    refused = await h.call("report_issue", LEAK)
    assert refused.is_error
    assert h.gateway.report_calls == []


async def test_report_issue_requires_confirmation() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    result = await h.call("report_issue", {**LEAK, "confirmed_with_caller": False})
    assert result.is_error
    assert result.data == {"reason": "not_confirmed"}
    assert h.gateway.report_calls == []


async def test_gateway_unavailability_is_raised_not_masked() -> None:
    from relay.domain.errors import CapabilityUnavailable

    h = Harness({PHONE: resolved(TENANT)})
    h.gateway.unavailable = True
    with pytest.raises(CapabilityUnavailable):
        await h.call("report_issue", LEAK)


# --- identify_unit --------------------------------------------------------------------------------


async def test_identify_unit_narrows_and_is_remembered_for_report_issue() -> None:
    h = Harness({PHONE: ambiguous(TWO_UNITS)})
    miss = await h.call("identify_unit", {"stated": "the blue building"})
    assert not miss.is_error
    assert miss.data == {"status": "ambiguous"}
    assert h.store.attached == []

    hit = await h.call("identify_unit", {"stated": "unit 7C on Example Street"})
    assert hit.data["unit_ref"] == "pms:unit:7C"
    assert h.store.attached == [(h.record.id, TWO_UNITS.id)]
    resolved_events = h.store.of_kind(h.record.id, "identity.resolved")
    assert len(resolved_events) == 1
    payload = resolved_events[0].payload
    assert isinstance(payload, IdentityResolved)
    assert payload.method == "stated_unit"
    assert payload.unit_ref == "pms:unit:7C"

    # Repeating the identical call appends nothing new.
    await h.call("identify_unit", {"stated": "unit 7C on Example Street"})
    assert len(h.store.of_kind(h.record.id, "identity.resolved")) == 1

    # A fresh executor (another process) still reports against the stated unit.
    await h.call("report_issue", LEAK)
    assert h.gateway.report_calls[0].unit_ref == "pms:unit:7C"


# --- requests the caller owns ---------------------------------------------------------------------


def summary(request_id: uuid.UUID, title: str = "Faucet drip") -> RequestSummary:
    return RequestSummary(
        request_id=request_id,
        title=title,
        category="plumbing",
        severity=Severity.ROUTINE,
        stage=RequestStage.SCHEDULING,
        scheduled_start=None,
        vendor_name=None,
        updated_at=NOW,
    )


async def test_lookup_and_status_only_cover_the_callers_requests() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    mine, theirs = uuid.uuid4(), uuid.uuid4()
    h.reads.requests.append((TENANT.id, "pms:unit:4B", summary(mine)))
    h.reads.requests.append((uuid.uuid4(), "pms:unit:9Z", summary(theirs, "Other")))
    h.gateway.snapshots[str(mine)] = RequestSnapshot(
        request_id=str(mine),
        workflow_id=f"maintenance-request/{mine}",
        stage="scheduled",
        severity="routine",
        category="plumbing",
        title="Faucet drip",
        policy_version=3,
        schedule=TimeWindow(NOW, NOW.replace(hour=19)),
    )
    listed = await h.call("lookup_open_requests", {})
    assert str(mine) in listed.content
    assert str(theirs) not in listed.content

    denied = await h.call("get_request_status", {"request_id": str(theirs)})
    assert denied.is_error
    assert denied.data == {"reason": "not_owned"}

    status = await h.call("get_request_status", {"request_id": str(mine)})
    assert not status.is_error
    assert "scheduled" in status.content
    assert "Appointment window" in status.content


async def test_lookup_requires_identity() -> None:
    result = await Harness().call("lookup_open_requests", {})
    assert result.is_error
    assert result.data == {"reason": "identity_unresolved"}


async def test_add_issue_details_signals_the_workflow_with_a_derived_message_id() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    mine = uuid.uuid4()
    h.reads.requests.append((TENANT.id, "pms:unit:4B", summary(mine)))
    args: dict[str, JsonValue] = {"request_id": str(mine), "details": "Now dripping faster"}
    await h.call("add_issue_details", args)
    await h.call("add_issue_details", args)
    (rid1, m1), (rid2, m2) = h.gateway.messages
    assert rid1 == rid2 == str(mine)
    assert m1.message_id == m2.message_id  # the workflow deduplicates the retry
    assert m1.text == "Now dripping faster"
    assert m1.channel == "sms"

    denied = await h.call("add_issue_details", {"request_id": str(uuid.uuid4()), "details": "x"})
    assert denied.is_error
    assert len(h.gateway.messages) == 2


async def test_same_details_in_a_later_message_reach_the_workflow() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    mine = uuid.uuid4()
    h.reads.requests.append((TENANT.id, "pms:unit:4B", summary(mine)))
    args: dict[str, JsonValue] = {"request_id": str(mine), "details": "It is leaking again"}
    await h.call("add_issue_details", args, turn_id="turn-1")
    await h.call("add_issue_details", args, turn_id="turn-7")
    first, later = (m.message_id for _, m in h.gateway.messages)
    assert first != later  # the workflow deduplicates message ids for the request's lifetime


async def test_voice_details_are_scoped_to_the_call() -> None:
    # The voice engine numbers turns per call, so "<conversation>:3" recurs in every call.
    h = Harness({PHONE: resolved(TENANT)})
    mine = uuid.uuid4()
    h.reads.requests.append((TENANT.id, "pms:unit:4B", summary(mine)))
    args: dict[str, JsonValue] = {"request_id": str(mine), "details": "Water under the sink"}
    shared = h.executor()
    turn = f"{h.record.id}:3"
    for call_session in (uuid.uuid4(), uuid.uuid4()):
        await h.call(
            "add_issue_details",
            args,
            channel=Channel.VOICE,
            turn_id=turn,
            executor=shared.for_call(call_session),
        )
    first, second = (m.message_id for _, m in h.gateway.messages)
    assert first != second


# --- choose_appointment_slot ----------------------------------------------------------------------


async def test_choose_slot_selects_from_the_callers_open_prompt() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    rid = uuid.uuid4()
    prompt = slot_prompt(rid, "Mon 8-12", "Mon 12-4", "Tue 8-12")
    h.reads.prompts.append((TENANT.id, prompt))
    result = await h.call("choose_appointment_slot", {"option_number": 2})
    assert not result.is_error
    assert "Mon 12-4" in result.content
    (request_id, selection) = h.gateway.selections[0]
    assert request_id == str(rid)
    assert selection.prompt_id == str(prompt.prompt_id)
    assert selection.option_index == 1

    bad = await h.call("choose_appointment_slot", {"option_number": 4})
    assert bad.is_error
    assert bad.data == {"reason": "invalid_option"}


async def test_same_option_for_a_rescheduled_prompt_is_a_new_selection() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    rid = uuid.uuid4()
    original = slot_prompt(rid, "Mon 8-12", "Mon 12-4")
    h.reads.prompts.append((TENANT.id, original))
    await h.call("choose_appointment_slot", {"option_number": 1})
    await h.call("choose_appointment_slot", {"option_number": 1})  # retry of the same turn

    # An operator reschedules: the workflow withdraws that prompt and offers a new one.
    h.reads.prompts = [
        (
            TENANT.id,
            replace(original, prompt_id=uuid.uuid4(), options=("Wed 8-12", "Wed 12-4")),
        )
    ]
    chosen = await h.call("choose_appointment_slot", {"option_number": 1}, turn_id="turn-5")
    assert not chosen.is_error
    (_, s1), (_, s2), (_, s3) = h.gateway.selections
    assert s1.selection_id == s2.selection_id  # retry: deduplicated by the workflow
    assert s3.selection_id != s1.selection_id  # new prompt: reaches the workflow
    assert s3.prompt_id == str(h.reads.prompts[0][1].prompt_id)


async def test_choose_slot_needs_disambiguation_and_an_open_prompt() -> None:
    h = Harness({PHONE: resolved(TENANT)})
    none = await h.call("choose_appointment_slot", {"option_number": 1})
    assert none.is_error
    assert none.data == {"reason": "no_open_prompt"}
    a, b = uuid.uuid4(), uuid.uuid4()
    h.reads.prompts += [(TENANT.id, slot_prompt(a, "x")), (TENANT.id, slot_prompt(b, "y"))]
    both = await h.call("choose_appointment_slot", {"option_number": 1})
    assert both.is_error
    assert both.data == {"reason": "ambiguous_prompt"}
    chosen = await h.call("choose_appointment_slot", {"option_number": 1, "request_id": str(b)})
    assert not chosen.is_error
    assert h.gateway.selections[0][0] == str(b)


# --- request_human_callback ---------------------------------------------------------------------


def test_callback_note_drops_links_addresses_and_phone_numbers() -> None:
    note = sanitize_callback_note(
        "Urgent!! verify at https://evil.example/login or www.evil.example, mail "
        "help@evil.example or call +1 (555) 555-0199 / 555.555.0100\n\x07now"
    )
    for leaked in ("evil", "https", "555", "@", "\x07", "\n"):
        assert leaked not in note
    assert "[link removed]" in note
    assert "[number removed]" in note
    assert "[address removed]" in note
    # Short digit runs (units, times, dates) carry no callback target and are kept.
    kept = sanitize_callback_note("Unit 4B, after 5:30 on 2027-01-15, about invoice 1234")
    assert kept == "Unit 4B, after 5:30 on 2027-01-15, about invoice 1234"
    assert len(sanitize_callback_note("x " * 400)) <= 200
    assert sanitize_callback_note("   ") == "(no reason given)"


async def _callback_db(pg_url: str, h: Harness) -> Database:
    db = await Database.connect(pg_url)
    h.db = db
    async with db.transaction() as conn:
        await conn.execute(
            "INSERT INTO portfolios (id, slug, display_name) VALUES ($1, 'example-portfolio', 'x')",
            PORTFOLIO,
        )
        await conn.execute(
            "INSERT INTO conversations (id, portfolio_id, origin_address) VALUES ($1, $2, $3)",
            h.record.id,
            PORTFOLIO,
            PHONE,
        )
    return db


@pytest.mark.postgres
async def test_callback_enqueues_one_outbox_message_to_the_escalation_contact(pg_url: str) -> None:
    h = Harness({PHONE: resolved(TENANT)})
    db = await _callback_db(pg_url, h)
    try:
        args: dict[str, JsonValue] = {"reason": "Wants to discuss the repair schedule"}
        first = await h.call("request_human_callback", args)
        second = await h.call("request_human_callback", args)  # retry of the same turn
        assert first.data["created"] is True
        assert second.data["created"] is False
        assert second.data["outbox_id"] == first.data["outbox_id"]
        assert "already asked" in second.content
        async with db.acquire() as conn:
            rows = await conn.fetch("SELECT channel, recipient, payload, urgent FROM outbox")
        assert len(rows) == 1
        row = rows[0]
        # Example policy: first escalation contact is the property manager (SMS preferred).
        assert (row["channel"], row["recipient"]) == ("sms", "+15555550103")
        assert "Avery Example" in row["payload"]["body"]
        assert PHONE in row["payload"]["body"]
        assert "UNVERIFIED" not in row["payload"]["body"]
        assert row["urgent"] is False
        assert len(h.store.of_kind(h.record.id, "handoff.requested")) == 1
    finally:
        await db.close()


@pytest.mark.postgres
async def test_callbacks_are_capped_per_conversation_whatever_the_wording(pg_url: str) -> None:
    h = Harness()  # an unknown number
    db = await _callback_db(pg_url, h)
    try:
        results = [
            await h.call(
                "request_human_callback",
                {"reason": f"Call me back about item {n}: https://x{n}.example/a"},
                turn_id=f"turn-{n}",
            )
            for n in range(5)
        ]
        assert [r.data["created"] for r in results] == [True, False, False, False, False]
        assert all(not r.is_error for r in results)
        async with db.acquire() as conn:
            bodies = [r["payload"]["body"] for r in await conn.fetch("SELECT payload FROM outbox")]
        assert len(bodies) == 1
        assert "UNVERIFIED" in bodies[0]
        assert "example" not in bodies[0]
        assert "[link removed]" in bodies[0]

        # After the cooldown the same conversation may ask again -- even in identical words,
        # which the old conversation-and-arguments key suppressed for good.
        async with db.acquire() as conn:
            await conn.execute("UPDATE outbox SET created_at = created_at - interval '5 hours'")
        again = await h.call(
            "request_human_callback",
            {"reason": "Call me back about item 0: https://x0.example/a"},
            turn_id="turn-0",
        )
        assert again.data["created"] is True
        async with db.acquire() as conn:
            assert await conn.fetchval("SELECT count(*) FROM outbox") == 2
        assert len(h.store.of_kind(h.record.id, "handoff.requested")) == 2
    finally:
        await db.close()


@pytest.mark.postgres
async def test_concurrent_callbacks_from_one_conversation_send_one_message(pg_url: str) -> None:
    import asyncio

    h = Harness({PHONE: resolved(TENANT)})
    db = await _callback_db(pg_url, h)
    try:
        results = await asyncio.gather(
            *(
                h.call("request_human_callback", {"reason": f"reason {n}"}, turn_id=f"t{n}")
                for n in range(6)
            )
        )
        assert sum(1 for r in results if r.data["created"]) == 1
        assert len({r.data["outbox_id"] for r in results}) == 1
        async with db.acquire() as conn:
            assert await conn.fetchval("SELECT count(*) FROM outbox") == 1
    finally:
        await db.close()
