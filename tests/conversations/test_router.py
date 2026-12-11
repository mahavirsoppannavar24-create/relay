"""Inbound routing and the leased inbox processor: re-delivery after crashes, prompt answers
as workflow signals, deterministic emergency handling scoped to incidents, per-sender
ordering with the emergency exemption, concurrent batches and lease fencing."""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import pytest

from relay.conversations.context import PgContextAssembler
from relay.conversations.escalation import REPORT_PENDING_REASON, SafetyEscalator, safety_request_id
from relay.conversations.events import StoredEvent
from relay.conversations.identity import PgIdentityResolver
from relay.conversations.policy_cache import ActivePolicyCache
from relay.conversations.protocols import RouteOutcome
from relay.conversations.router import InboxProcessor, InboxSettings, PgInboundRouter
from relay.conversations.store import PgConversationStore
from relay.domain.enums import Channel
from relay.domain.errors import CapabilityUnavailable
from relay.observability import names
from relay.storage.db import Database
from relay.storage.inbox import InboundMessage, record_inbound
from relay.workflows.contracts import SlotSelection, TenantMessage
from tests.conversations.support import (
    EMAIL_ADDRESS,
    SMS_NUMBER,
    T0,
    FakeGateway,
    FixedClock,
    RecordingResponder,
    RecordingSummarizer,
    Seeded,
    outbox_rows,
    record_sms,
    seed_prompt,
    seed_request,
    seed_tenant,
)
from tests.testkit.telemetry import recorder

pytestmark = pytest.mark.postgres

TENANT = "+15555550111"
STRANGER = "+15555550166"
ON_CALL_SMS = "+15555550101"


@dataclass
class Rig:
    db: Database
    store: PgConversationStore
    router: PgInboundRouter
    gateway: FakeGateway
    responder: RecordingResponder

    def processor(self, owner: str = "worker-a", **settings: object) -> InboxProcessor:
        base = {"backoff_base": timedelta(0), "max_attempts": 3}
        base.update(settings)
        return InboxProcessor(
            self.db,
            self.router,
            owner=owner,
            settings=InboxSettings(**base),  # type: ignore[arg-type]
        )

    async def status(self, inbound_id: uuid.UUID) -> tuple[str, int, str | None]:
        async with self.db.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT status, attempts, last_error FROM inbound_messages WHERE id = $1",
                inbound_id,
            )
        return row["status"], row["attempts"], row["last_error"]

    async def conversation(self, inbound_id: uuid.UUID) -> uuid.UUID:
        async with self.db.acquire() as conn:
            cid = await conn.fetchval(
                "SELECT conversation_id FROM inbound_messages WHERE id = $1", inbound_id
            )
        assert isinstance(cid, uuid.UUID)
        return cid

    async def events(self, inbound_id: uuid.UUID) -> list[tuple[str, Any]]:
        cid = await self.conversation(inbound_id)
        async with self.db.acquire() as conn:
            rows = await conn.fetch(
                "SELECT kind, payload FROM conversation_events WHERE conversation_id = $1 "
                "ORDER BY seq",
                cid,
            )
        return [(r["kind"], r["payload"]) for r in rows]

    async def kinds(self, inbound_id: uuid.UUID) -> list[str]:
        return [k for k, _ in await self.events(inbound_id)]

    async def relations(self, inbound_id: uuid.UUID) -> list[tuple[str, str]]:
        return [
            (p["relation"], p["request_id"])
            for k, p in await self.events(inbound_id)
            if k == "request.linked"
        ]


def make_rig(db: Database, clock: FixedClock, responder: RecordingResponder | None = None) -> Rig:
    store = PgConversationStore(db, clock=clock)
    gateway = FakeGateway()
    responder = responder or RecordingResponder(store)
    router = PgInboundRouter(
        db,
        store,
        PgIdentityResolver(db, None, timedelta(hours=12), clock=clock),
        PgContextAssembler(db, store, RecordingSummarizer(), clock=clock),
        responder,
        gateway,
        SafetyEscalator(store, gateway),
        ActivePolicyCache(db),
        clock=clock,
    )
    return Rig(db, store, router, gateway, responder)


@pytest.fixture
def rig(db: Database, clock: FixedClock) -> Rig:
    return make_rig(db, clock)


def by_channel(rows: list[Any], channel: str, recipient: str | None = None) -> list[Any]:
    return [
        r
        for r in rows
        if r["channel"] == channel and (recipient is None or r["recipient"] == recipient)
    ]


async def test_prompt_answer_redelivered_after_crash_signals_once(rig: Rig, seeded: Seeded) -> None:
    party = await seed_tenant(rig.db, seeded.portfolio_id, name="Ana Ruiz", phone=TENANT)
    prompt, request = await seed_prompt(
        rig.db, seeded.portfolio_id, party, kind="slot_selection", options=3
    )
    inbound = await record_sms(rig.db, seeded.portfolio_id, body="Option 2", from_number=TENANT)
    # The worker dies after the workflow accepted the signal but before anything else.
    rig.gateway.crash_after_signal = 1
    processor = rig.processor()

    assert await processor.run_once() == 1
    status, attempts, error = await rig.status(inbound)
    assert (status, attempts) == ("pending", 1)
    assert error is not None
    assert "simulated crash" in error

    assert await processor.run_once() == 1
    assert (await rig.status(inbound))[0] == "done"
    assert len(rig.gateway.signals) == 2, "the signal is re-sent after the crash..."
    assert len(rig.gateway.signal_ids()) == 1, "...with the same id, so the workflow dedupes"
    request_id, _, signal = rig.gateway.signals[0]
    assert request_id == str(request)
    assert isinstance(signal, SlotSelection)
    assert (signal.prompt_id, signal.option_index) == (str(prompt), 1)
    assert (await rig.kinds(inbound)).count("message.received") == 1
    assert (await rig.kinds(inbound)).count("prompt.resolved") == 1
    assert rig.responder.calls == []
    assert await processor.run_once() == 0


async def test_expired_lease_is_reclaimed_and_late_worker_is_fenced(
    rig: Rig, seeded: Seeded
) -> None:
    inbound = await record_sms(
        rig.db, seeded.portfolio_id, body="My dishwasher is not draining", from_number=TENANT
    )
    crashed, survivor = rig.processor("worker-a"), rig.processor("worker-b")
    stale = await crashed.claim()
    assert [c.id for c in stale] == [inbound]
    assert await survivor.claim() == [], "a leased row is invisible to other workers"
    await expire_leases(rig.db)
    assert await survivor.run_once() == 1
    assert (await rig.status(inbound))[:2] == ("done", 2)

    # The original worker wakes up and finishes its stale attempt: harmless and fenced.
    await crashed._process(stale[0])
    assert (await rig.status(inbound))[0] == "done"
    replies = [r for r in await outbox_rows(rig.db) if r["channel"] == "sms"]
    assert len(replies) == 1
    assert len(rig.responder.calls) == 2
    assert (await rig.kinds(inbound)).count("message.received") == 1
    assert (await rig.kinds(inbound)).count("assistant.utterance") == 1


async def expire_leases(db: Database) -> None:
    async with db.acquire() as conn:
        await conn.execute(
            "UPDATE inbound_messages SET lease_expires_at = now() - interval '1 second' "
            "WHERE status = 'processing'"
        )


async def test_a_worker_reclaiming_its_own_row_fences_its_stale_attempt(
    rig: Rig, seeded: Seeded
) -> None:
    """The owner alone is not a fencing token: the same worker can hold an expired and a
    fresh lease on one row. The attempt number tells them apart."""
    inbound = await record_sms(rig.db, seeded.portfolio_id, body="hello", from_number=TENANT)
    worker = rig.processor("worker-a")
    first = await worker.claim()
    await expire_leases(rig.db)
    second = await worker.claim()
    assert [(c.id, c.attempt) for c in first + second] == [(inbound, 1), (inbound, 2)]

    await worker._failed(first[0], RuntimeError("stale attempt timed out"))
    assert (await rig.status(inbound))[:2] == ("processing", 2), "stale outcome ignored"
    await worker._process(second[0])
    assert (await rig.status(inbound))[0] == "done"


async def test_a_batch_is_routed_concurrently(
    db: Database, clock: FixedClock, seeded: Seeded
) -> None:
    """Each row's lease starts at the claim; rows routed one after another would outlive
    it. Two replies that can only finish together prove the batch runs concurrently."""

    class RendezvousResponder(RecordingResponder):
        barrier = asyncio.Barrier(2)

        async def respond(self, **kwargs: Any) -> None:
            async with asyncio.timeout(5):
                await self.barrier.wait()
            await super().respond(**kwargs)

    rig = make_rig(db, clock, RendezvousResponder(PgConversationStore(db, clock=clock)))
    a = await record_sms(rig.db, seeded.portfolio_id, body="fridge is warm", from_number=TENANT)
    b = await record_sms(rig.db, seeded.portfolio_id, body="door sticks", from_number=STRANGER)
    assert await rig.processor().run_once() == 2
    assert [(await rig.status(i))[0] for i in (a, b)] == ["done", "done"]


async def test_dialogue_reply_context_is_bounded_at_the_trigger(rig: Rig, seeded: Seeded) -> None:
    await seed_tenant(rig.db, seeded.portfolio_id, name="Ana Ruiz", phone=TENANT)
    inbound = await record_sms(
        rig.db, seeded.portfolio_id, body="The dishwasher leaks a little", from_number=TENANT
    )
    assert await rig.router.route(inbound) is RouteOutcome.DIALOGUE_REPLY
    context, trigger = rig.responder.calls[0]
    assert context.history[-1].role == "user"
    assert context.history[-1].text == "The dishwasher leaks a little"
    assert context.through_seq == trigger.seq
    assert context.facts.display_name == "Ana Ruiz"


async def test_unresolved_emergency_pages_and_sends_guidance_without_model(
    rig: Rig, seeded: Seeded
) -> None:
    first = await record_sms(
        rig.db, seeded.portfolio_id, body="I smell gas in the kitchen", from_number=STRANGER
    )
    second = await record_sms(
        rig.db, seeded.portfolio_id, body="the gas smell is getting worse", from_number=STRANGER
    )
    assert await rig.router.route(first) is RouteOutcome.EMERGENCY_ESCALATED
    assert await rig.router.route(second) is RouteOutcome.EMERGENCY_ESCALATED

    rows = await outbox_rows(rig.db)
    pages = by_channel(rows, "page")
    staff = by_channel(rows, "sms", ON_CALL_SMS)
    texts = by_channel(rows, "sms", STRANGER)
    assert len(pages) == 1, "the near-duplicate belongs to the same incident"
    assert pages[0]["recipient"] == "on-call-primary"
    assert pages[0]["payload"]["severity"] == "emergency"
    assert pages[0]["payload"]["details"]["reporter_contact"] == STRANGER
    # The pager alone is not enough: the contact's SMS goes out too, as the workflow does.
    assert len(staff) == 1
    assert STRANGER in staff[0]["payload"]["body"]
    assert len(texts) == 1
    assert texts[0]["payload"]["body"] == seeded.policy.safety.guidance["gas"].sms
    assert texts[0]["payload"]["from_number"] == SMS_NUMBER
    assert rig.responder.calls == [], "no model call on the emergency path"
    assert rig.gateway.reports == []
    kinds = await rig.kinds(first)
    assert kinds.count("safety.detected") == 2
    assert kinds.count("message.queued") == 1


async def test_unresolved_caller_new_incidents_page_again(
    rig: Rig, seeded: Seeded, clock: FixedClock
) -> None:
    """Repeats of one rule within the window share a page; a different rule, or the same
    rule after the window, is a new incident that reaches the on-call human."""
    script = [
        (T0, "I smell gas in the kitchen"),
        (T0 + timedelta(minutes=10), "the gas smell is still there"),
        (T0 + timedelta(minutes=15), "there is a fire, smoke everywhere"),
        (T0 + timedelta(days=3), "I smell gas again"),
    ]
    inbound: list[uuid.UUID] = []
    for at, body in script:
        clock.advance(at - clock.now())
        inbound.append(
            await record_sms(
                rig.db, seeded.portfolio_id, body=body, from_number=STRANGER, received_at=at
            )
        )
        assert await rig.router.route(inbound[-1]) is RouteOutcome.EMERGENCY_ESCALATED
    assert len({await rig.conversation(i) for i in inbound}) == 1, "one long-lived thread"

    rows = await outbox_rows(rig.db)
    pages = by_channel(rows, "page")
    assert len(pages) == 3
    assert len({p["payload"]["dedup_key"] for p in pages}) == 3, "three separate incidents"
    assert [p["payload"]["details"]["rule_ids"] for p in pages] == [
        "gas-odor",
        "fire-smoke",
        "gas-odor",
    ]
    assert len(by_channel(rows, "sms", ON_CALL_SMS)) == 3
    guidance = seeded.policy.safety.guidance
    assert [t["payload"]["body"] for t in by_channel(rows, "sms", STRANGER)] == [
        guidance["gas"].sms,
        guidance["fire"].sms,
        guidance["gas"].sms,
    ]


async def test_resolved_emergency_reports_issue_with_derived_request_id(
    rig: Rig, seeded: Seeded
) -> None:
    await seed_tenant(rig.db, seeded.portfolio_id, name="Ana Ruiz", phone=TENANT)
    first = await record_sms(rig.db, seeded.portfolio_id, body="gas leak!!", from_number=TENANT)
    second = await record_sms(
        rig.db, seeded.portfolio_id, body="still smells of gas", from_number=TENANT
    )
    assert await rig.router.route(first) is RouteOutcome.EMERGENCY_ESCALATED
    assert await rig.router.route(second) is RouteOutcome.EMERGENCY_ESCALATED

    reports = rig.gateway.started()
    assert len(reports) == 1
    report = reports[0]
    assert report.conversation_id is not None
    request_id = str(safety_request_id(uuid.UUID(report.conversation_id), "gas-odor"))
    assert report.request_id == request_id
    assert report.policy_version == seeded.policy_version
    assert report.unit_label == "Unit 4B"
    assert report.safety_precheck is not None
    assert report.safety_precheck.severity == "emergency"
    assert report.safety_precheck.guidance_delivered_via == ["sms"]
    rows = await outbox_rows(rig.db)
    assert [r["channel"] for r in rows] == ["sms"], "the workflow pages; we only send guidance"
    # The repeat is a follow-up of the open incident: its text reaches the workflow, which
    # records it and re-runs deterministic safety on it.
    assert [(rid, type(sig)) for rid, _, sig in rig.gateway.signals] == [
        (request_id, TenantMessage)
    ]
    signal = rig.gateway.signals[0][2]
    assert isinstance(signal, TenantMessage)
    assert signal.text == "still smells of gas"
    assert await rig.relations(first) == [("created", request_id), ("follow_up", request_id)]


async def test_repeat_with_unreadable_workflow_state_is_a_follow_up(
    rig: Rig, seeded: Seeded
) -> None:
    """A request with no projection row yet has just started; if its state cannot be read
    the repeat is treated as part of it (that workflow pages) rather than failing."""
    await seed_tenant(rig.db, seeded.portfolio_id, name="Ana Ruiz", phone=TENANT)
    first = await record_sms(rig.db, seeded.portfolio_id, body="gas leak", from_number=TENANT)
    assert await rig.router.route(first) is RouteOutcome.EMERGENCY_ESCALATED
    rig.gateway.fail_snapshots = CapabilityUnavailable("workflows", "query timed out")
    second = await record_sms(rig.db, seeded.portfolio_id, body="gas smell", from_number=TENANT)
    assert await rig.router.route(second) is RouteOutcome.EMERGENCY_ESCALATED
    assert len(rig.gateway.started()) == 1
    assert [rel for rel, _ in await rig.relations(second)] == ["created", "follow_up"]
    assert by_channel(await outbox_rows(rig.db), "page") == []


@pytest.mark.parametrize("closed_in", ["projection", "workflow"])
async def test_same_emergency_after_the_request_closed_opens_a_new_request(
    rig: Rig, seeded: Seeded, clock: FixedClock, closed_in: str
) -> None:
    """The conversation outlives the request: a gas smell three days after the first
    request closed must start a new request (whose workflow pages), not be absorbed by the
    closed one. The closure is seen in the projection or, when the projection has no row
    for the request, by asking the workflow."""
    party = await seed_tenant(rig.db, seeded.portfolio_id, name="Ana Ruiz", phone=TENANT)
    first = await record_sms(rig.db, seeded.portfolio_id, body="I smell gas", from_number=TENANT)
    assert await rig.router.route(first) is RouteOutcome.EMERGENCY_ESCALATED
    conversation_id = await rig.conversation(first)
    r0 = safety_request_id(conversation_id, "gas-odor")
    rig.gateway.close(str(r0))
    if closed_in == "projection":
        async with rig.db.acquire() as conn:
            unit = await conn.fetchval(
                "SELECT unit_ref FROM occupancies WHERE party_id = $1", party
            )
        await seed_request(rig.db, seeded.portfolio_id, unit_ref=unit, request_id=r0,
                           stage="closed")  # fmt: skip

    later = T0 + timedelta(days=3)
    clock.advance(later - clock.now())
    again = await record_sms(
        rig.db, seeded.portfolio_id, body="I smell gas again", from_number=TENANT,
        received_at=later,
    )  # fmt: skip
    assert await rig.router.route(again) is RouteOutcome.EMERGENCY_ESCALATED

    r1 = safety_request_id(conversation_id, "gas-odor", 1)
    assert [r.request_id for r in rig.gateway.started()] == [str(r0), str(r1)]
    assert rig.gateway.signals == [], "nothing is signalled to the closed request"
    assert await rig.relations(again) == [("created", str(r0)), ("created", str(r1))]
    guidance = by_channel(await outbox_rows(rig.db), "sms", TENANT)
    assert len(guidance) == 2, "each incident gets the guidance"


async def test_detection_merged_into_an_open_request_follows_it_up(
    rig: Rig, seeded: Seeded
) -> None:
    party = await seed_tenant(rig.db, seeded.portfolio_id, name="Ana Ruiz", phone=TENANT)
    first = await record_sms(rig.db, seeded.portfolio_id, body="gas leak", from_number=TENANT)
    assert await rig.router.route(first) is RouteOutcome.EMERGENCY_ESCALATED
    conversation_id = await rig.conversation(first)
    async with rig.db.acquire() as conn:
        unit = await conn.fetchval("SELECT unit_ref FROM occupancies WHERE party_id = $1", party)
    survivor = await seed_request(rig.db, seeded.portfolio_id, unit_ref=unit,
                                  stage="awaiting_emergency_ack")  # fmt: skip
    r0 = safety_request_id(conversation_id, "gas-odor")
    rig.gateway.close(str(r0), "merged")
    await seed_request(rig.db, seeded.portfolio_id, unit_ref=unit, request_id=r0,
                       stage="merged", duplicate_of=survivor)  # fmt: skip

    second = await record_sms(rig.db, seeded.portfolio_id, body="gas smell is stronger",
                              from_number=TENANT)  # fmt: skip
    assert await rig.router.route(second) is RouteOutcome.EMERGENCY_ESCALATED
    assert len(rig.gateway.started()) == 1
    assert [rid for rid, _, _ in rig.gateway.signals] == [str(survivor)]
    assert (await rig.relations(second))[-1] == ("follow_up", str(survivor))


async def test_workflow_outage_pages_directly_then_retries_the_report(
    rig: Rig, seeded: Seeded
) -> None:
    rec = recorder()

    def escalations(outcome: str, path: str) -> float:
        attrs = {names.ATTR_OUTCOME: outcome, names.ATTR_PATH: path}
        return rec.count(names.M_SAFETY_ESCALATIONS, **attrs)

    owed, completed = (
        escalations("report_owed", "detection"),
        escalations("report_completed", "retry"),
    )
    lag_before = rec.count(names.M_INBOX_LAG, **{names.ATTR_OUTCOME: "claimed"})
    await seed_tenant(rig.db, seeded.portfolio_id, name="Ana Ruiz", phone=TENANT)
    inbound = await record_sms(rig.db, seeded.portfolio_id, body="I smell gas", from_number=TENANT)
    rig.gateway.fail_reports = CapabilityUnavailable("workflows", "connection refused")
    processor = rig.processor()
    await processor.run_once()
    # Operators can alert on an owed report, and see how long the message waited.
    assert escalations("report_owed", "detection") == owed + 1
    assert rec.count(names.M_INBOX_LAG, **{names.ATTR_OUTCOME: "claimed"}) == lag_before + 1
    assert rec.count(names.M_INBOX_LAG, **{names.ATTR_OUTCOME: "emergency_escalated"}) >= 1
    span = rec.spans(names.SPAN_SAFETY_ESCALATE)[-1]
    assert span.attributes is not None
    assert span.attributes[names.ATTR_OUTCOME] == "report_owed"
    # The row is done -- holding it back would hold back the sender's later messages --
    # and the owed report is recorded in the conversation log.
    assert (await rig.status(inbound))[0] == "done"
    rows = await outbox_rows(rig.db)
    assert len(by_channel(rows, "page")) == 1
    assert len(by_channel(rows, "sms", ON_CALL_SMS)) == 1
    assert (
        "workflow service unavailable" in by_channel(rows, "sms", ON_CALL_SMS)[0]["payload"]["body"]
    )
    assert len(by_channel(rows, "sms", TENANT)) == 1
    pending = [p for k, p in await rig.events(inbound) if k == "handoff.requested"]
    assert [p["reason"] for p in pending] == [REPORT_PENDING_REASON]

    assert await processor.retry_safety_reports() == 0, "still down: nothing completes"
    assert len(await outbox_rows(rig.db)) == len(rows), "and nobody is paged twice"

    rig.gateway.fail_reports = None
    assert await processor.retry_safety_reports() == 1
    assert escalations("report_completed", "retry") == completed + 1
    reports = rig.gateway.started()
    assert len(reports) == 1
    report = reports[0]
    assert report.request_id == str(safety_request_id(await rig.conversation(inbound), "gas-odor"))
    assert report.issue.description == "I smell gas"
    assert report.issue.source_event_id == str(inbound)
    assert report.safety_precheck is not None
    assert report.safety_precheck.guidance_delivered_via == ["sms"]
    assert len(await outbox_rows(rig.db)) == len(rows), "page and guidance were not repeated"
    assert await processor.retry_safety_reports() == 0
    assert await rig.relations(inbound) == [("created", report.request_id)]


async def test_emergency_is_not_held_behind_the_senders_stuck_message(
    rig: Rig, seeded: Seeded
) -> None:
    """Per-sender ordering must not delay deterministic safety: the tenant's reply is
    retrying (the workflow signal keeps failing) when their next text reports sparks."""
    party = await seed_tenant(rig.db, seeded.portfolio_id, name="Ana Ruiz", phone=TENANT)
    await seed_prompt(rig.db, seeded.portfolio_id, party, kind="slot_selection", options=3)
    stuck = await record_sms(rig.db, seeded.portfolio_id, body="1", from_number=TENANT)
    rig.gateway.crash_after_signal = 10
    processor = rig.processor(backoff_base=timedelta(minutes=5), max_attempts=8)
    assert await processor.run_once() == 1
    assert (await rig.status(stuck))[0] == "pending"

    emergency = await record_sms(
        rig.db, seeded.portfolio_id, body="sparks and smoke coming from the outlet",
        from_number=TENANT, received_at=T0 + timedelta(seconds=30),
    )  # fmt: skip
    assert await processor.claim() == [], "ordinary claims still respect the sender's order"
    assert await processor.run_once() == 1
    assert (await rig.status(emergency))[0] == "done"
    assert (await rig.status(stuck))[0] == "pending"
    assert [r.safety_precheck.severity for r in rig.gateway.started() if r.safety_precheck] == [
        "emergency"
    ]


async def test_unusable_answer_gets_clarification_and_no_signal(rig: Rig, seeded: Seeded) -> None:
    party = await seed_tenant(rig.db, seeded.portfolio_id, name="Ana Ruiz", phone=TENANT)
    await seed_prompt(rig.db, seeded.portfolio_id, party, kind="slot_selection", options=3)
    inbound = await record_sms(rig.db, seeded.portfolio_id, body="9", from_number=TENANT)
    assert await rig.router.route(inbound) is RouteOutcome.CLARIFICATION_SENT
    assert await rig.router.route(inbound) is RouteOutcome.CLARIFICATION_SENT
    rows = await outbox_rows(rig.db)
    assert len(rows) == 1
    assert "1 to 3" in rows[0]["payload"]["body"]
    assert rig.gateway.signals == []
    assert rig.responder.calls == []


async def test_unconfigured_destination_is_unroutable(rig: Rig, seeded: Seeded) -> None:
    inbound = await record_sms(
        rig.db, seeded.portfolio_id, body="hello", from_number=TENANT, to_number="+15555550000"
    )
    processor = rig.processor()
    await processor.run_once()
    assert await rig.status(inbound) == ("done", 1, "unroutable")


async def test_holding_reply_when_dialogue_is_unavailable(rig: Rig, seeded: Seeded) -> None:
    rig.responder.unavailable = True
    inbound = await record_sms(
        rig.db, seeded.portfolio_id, body="the fridge is warm", from_number=STRANGER
    )
    assert await rig.router.route(inbound) is RouteOutcome.DIALOGUE_REPLY
    rows = await outbox_rows(rig.db)
    replies = [r for r in rows if r["recipient"] == STRANGER]
    assert len(replies) == 1
    assert "get back to you" in replies[0]["payload"]["body"]
    assert "handoff.requested" in await rig.kinds(inbound)
    # "Someone will get back to you" is only true if someone is told: the policy's first
    # escalation contact gets a notice naming the unverified sender and how to reach them.
    escalation = seeded.policy.sla.escalation_chain[0].contact
    contact = seeded.policy.contacts[escalation]
    (notice,) = [r for r in rows if r["recipient"] != STRANGER]
    assert notice["recipient"] in (contact.sms, contact.email, escalation)
    assert notice["idempotency_key"].startswith("agent.callback/")
    text = notice["payload"].get("body") or notice["payload"].get("text") or ""
    assert "UNVERIFIED" in text
    assert STRANGER in text
    assert "fridge" not in text
    # Re-routing the same message (a crash before the inbox row was marked done) converges.
    assert await rig.router.route(inbound) is RouteOutcome.DIALOGUE_REPLY
    assert len(await outbox_rows(rig.db)) == len(rows)


async def test_per_sender_order_and_dead_letter(rig: Rig, seeded: Seeded) -> None:
    party = await seed_tenant(rig.db, seeded.portfolio_id, name="Ana Ruiz", phone=TENANT)
    await seed_prompt(rig.db, seeded.portfolio_id, party, kind="slot_selection", options=3)
    first = await record_sms(rig.db, seeded.portfolio_id, body="1", from_number=TENANT)
    second = await record_sms(
        rig.db, seeded.portfolio_id, body="thanks!", from_number=TENANT,
        received_at=T0 + timedelta(seconds=1),
    )  # fmt: skip
    other = await record_sms(rig.db, seeded.portfolio_id, body="hi", from_number=STRANGER)
    rig.gateway.crash_after_signal = 10
    processor = rig.processor(max_attempts=2)

    claimed = await processor.claim()
    assert {c.id for c in claimed} == {first, other}, "the later message waits for the earlier"
    for claim in claimed:
        await processor._process(claim)
    assert (await rig.status(first))[0] == "pending"
    retry = await processor.claim()
    assert [c.id for c in retry] == [first]
    await processor._process(retry[0])
    assert (await rig.status(first))[:2] == ("dead", 2)
    # A dead message no longer holds back the sender's later messages.
    assert [c.id for c in await processor.claim()] == [second]


async def _record_email(
    rig: Rig, portfolio_id: uuid.UUID, *, sender: str, body: str, verified: bool
) -> uuid.UUID:
    async with rig.db.transaction() as conn:
        result = await record_inbound(
            conn,
            InboundMessage(
                portfolio_id=portfolio_id,
                provider="sendgrid",
                provider_message_id=f"<{uuid.uuid4()}@mail.example.org>",
                channel=Channel.EMAIL,
                from_address=sender,
                to_address=EMAIL_ADDRESS,
                body=body,
                received_at=T0,
                sender_verified=verified,
                sender_auth="spf=fail dkim=none" if not verified else "dkim=pass",
            ),
        )
    return result.id


async def test_unauthenticated_email_is_not_treated_as_the_resident_it_names(
    rig: Rig, seeded: Seeded
) -> None:
    """Anyone can write a resident's address into From. Without an aligned SPF/DKIM pass
    the message is answered as from an unknown sender: no resident thread, no prompts."""
    answered: list[StoredEvent] = []

    async def respond(*, context: object, trigger: StoredEvent) -> None:
        answered.append(trigger)

    rig.responder.respond = respond  # type: ignore[method-assign]
    party = await seed_tenant(rig.db, seeded.portfolio_id, name="Ana Ruiz", phone=TENANT)
    async with rig.db.acquire() as conn:
        await conn.execute(
            "INSERT INTO contact_points (portfolio_id, kind, address, party_id, source) "
            "VALUES ($1, 'email', 'ana@example.org', $2, 'operator')",
            seeded.portfolio_id,
            party,
        )
    forged = await _record_email(
        rig, seeded.portfolio_id, sender="ana@example.org", body="Cancel my request", verified=False
    )
    assert await rig.router.route(forged) is RouteOutcome.DIALOGUE_REPLY
    events = dict(await rig.events(forged))
    assert events["identity.resolved"]["status"] == "unknown"
    assert events["identity.resolved"]["method"] == "sender_unverified"
    assert events["message.received"]["sender_verified"] is False
    async with rig.db.acquire() as conn:
        thread_party = await conn.fetchval(
            "SELECT party_id FROM conversations WHERE id = $1", await rig.conversation(forged)
        )
    assert thread_party is None

    genuine = await _record_email(
        rig, seeded.portfolio_id, sender="ana@example.org", body="Any update?", verified=True
    )
    assert await rig.router.route(genuine) is RouteOutcome.DIALOGUE_REPLY
    async with rig.db.acquire() as conn:
        thread_party = await conn.fetchval(
            "SELECT party_id FROM conversations WHERE id = $1", await rig.conversation(genuine)
        )
    assert thread_party == party
    assert len(answered) == 2
