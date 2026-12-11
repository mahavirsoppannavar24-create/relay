"""Activities against PostgreSQL: every activity executed twice has exactly one effect,
duplicate detection is serialised per unit, PMS creates survive a crash between the
provider call and the local record, and the whole lifecycle runs on the real activities."""

from __future__ import annotations

import asyncio
import dataclasses
import uuid
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from temporalio.testing import ActivityEnvironment

from relay.domain.enums import IssueCategory, Severity
from relay.domain.errors import CapabilityUnavailable, ProviderError
from relay.domain.ids import derive_key, request_hash
from relay.policy import store as policy_store
from relay.policy.model import Policy
from relay.storage import idempotency
from relay.storage.db import Database
from relay.workflows.contracts import (
    ActorRef,
    CompletionReport,
    ContractorResponse,
    IssueClassification,
    SlotSelection,
    TimeWindow,
    VerificationResponse,
    workflow_id_for,
)
from relay.workflows.maintenance import models as m
from relay.workflows.maintenance.activities import DatabasePolicySource, MaintenanceActivities
from relay.workflows.maintenance.gateway import TemporalWorkflowGateway
from relay.workflows.maintenance.worker import build_worker
from tests.testkit.temporal import time_skipping_env
from tests.workflows.fakes import EXAMPLE_POLICY, PORTFOLIO_ID, FakePMS, make_input

pytestmark = pytest.mark.postgres

T0 = datetime(2026, 12, 1, 15, 0, tzinfo=UTC)
SYSTEM = ActorRef("system", "test", "test")


class CountingPolicies:
    def __init__(self, inner: DatabasePolicySource) -> None:
        self.inner = inner
        self.calls = 0

    async def get(self, portfolio_id: uuid.UUID, version: int) -> Policy:
        self.calls += 1
        return await self.inner.get(portfolio_id, version)


class ScriptedClassifier:
    """Test double for the LLM classifier."""

    def __init__(self, outcome: IssueClassification | Exception) -> None:
        self.outcome = outcome

    async def classify(
        self, description: str, *, category_hint: IssueCategory | None
    ) -> IssueClassification:
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return self.outcome


@pytest.fixture
async def db(pg_url: str) -> AsyncIterator[Database]:
    database = await Database.connect(pg_url)
    async with database.transaction() as conn:
        await conn.execute(
            "INSERT INTO portfolios (id, slug, display_name)"
            " VALUES ($1, 'example-portfolio', 'Example')",
            uuid.UUID(PORTFOLIO_ID),
        )
        await policy_store.publish(
            conn,
            uuid.UUID(PORTFOLIO_ID),
            EXAMPLE_POLICY.read_text(),
            published_by="test",
            activate=True,
        )
    try:
        yield database
    finally:
        await database.close()


def activities(
    db: Database, pms: FakePMS | None = None, classifier: Any = None
) -> MaintenanceActivities:
    return MaintenanceActivities(
        db, policies=DatabasePolicySource(db), pms=pms, classifier=classifier
    )


async def run(fn: Any, arg: Any) -> Any:
    return await ActivityEnvironment().run(fn, arg)


def projection(request_id: str, unit: str = "pms:unit:501", **kw: Any) -> m.Projection:
    base = m.Projection(
        request_id=request_id,
        portfolio_id=PORTFOLIO_ID,
        workflow_id=workflow_id_for(request_id),
        unit_ref=unit,
        property_ref="pms:property:200",
        category="plumbing",
        severity="routine",
        stage="triage",
        title="Plumbing: sink",
        description="sink clogged",
        policy_version=1,
        reported_at=T0,
        as_of=T0,
        entries=[m.TimelineRecord("00001.reported", T0, "reported", SYSTEM, "reported")],
    )
    return replace(base, **kw)


async def count(db: Database, sql: str, *args: Any) -> int:
    async with db.acquire() as conn:
        return int(await conn.fetchval(sql, *args))


async def test_every_activity_run_twice_has_one_effect(db: Database) -> None:
    pms = FakePMS()
    pms.add_vendor("pms:vendor:2001", "+15555552001")
    acts = activities(db, pms)
    rid = str(uuid.uuid4())
    wid = workflow_id_for(rid)
    for _ in range(2):
        await run(acts.project, projection(rid))
    assert (
        await count(db, "SELECT count(*) FROM maintenance_requests WHERE id = $1", uuid.UUID(rid))
        == 1
    )
    assert (
        await count(
            db, "SELECT count(*) FROM request_timeline WHERE request_id = $1", uuid.UUID(rid)
        )
        == 1
    )

    decision = m.DecisionRecord(
        rid, "cmd-1", "approval", "approved", ActorRef("operator", "a", "A", ["approver"]), T0
    )
    for _ in range(2):
        await run(acts.record_decision, decision)
    assert await count(db, "SELECT count(*) FROM decisions WHERE command_id = 'cmd-1'") == 1

    batch = m.MessageBatch(
        PORTFOLIO_ID, rid, wid, T0, "America/Chicago", None,
        [m.OutboundMessage("request_received", "triage", "sms", "+15555550142", "hello"),
         m.OutboundMessage("emergency_page", "emergency.0", "page", "on-call-primary", "page",
                           urgent=True, page_contact="on-call-primary", page_severity="emergency",
                           page_dedup_key="dk-1")],
    )  # fmt: skip
    assert await run(acts.enqueue_messages, batch) == 2
    assert await run(acts.enqueue_messages, batch) == 0
    assert await count(db, "SELECT count(*) FROM outbox WHERE request_id = $1", uuid.UUID(rid)) == 2
    key = derive_key("request_received", wid, "triage", "+15555550142", 0)
    assert await count(db, "SELECT count(*) FROM outbox WHERE idempotency_key = $1", key) == 1

    # Acknowledging the page reuses its key and tells the pager what to do with it.
    ack = m.MessageBatch(
        PORTFOLIO_ID, rid, wid, T0, "America/Chicago", None,
        [m.OutboundMessage("emergency_page_acknowledge", "emergency.acknowledge", "page",
                           "on-call-primary", "acknowledged", urgent=True,
                           page_contact="on-call-primary", page_severity="emergency",
                           page_dedup_key="dk-1", page_action="acknowledge")],
    )  # fmt: skip
    assert await run(acts.enqueue_messages, ack) == 1
    async with db.acquire() as conn:
        payloads = await conn.fetch(
            "SELECT payload FROM outbox WHERE request_id = $1 AND channel = 'page' ORDER BY id",
            uuid.UUID(rid),
        )
    details = [(p["payload"]["dedup_key"], p["payload"]["details"]) for p in payloads]
    assert details == [("dk-1", {}), ("dk-1", {"event_action": "acknowledge"})]

    offer_spec = m.OfferSpec(PORTFOLIO_ID, rid, "pms:vendor:2001", 1, T0, T0 + timedelta(hours=2))
    created = [await run(acts.create_vendor_offer, offer_spec) for _ in range(2)]
    assert created[0].offer_id == created[1].offer_id
    assert created[0].code == created[1].code
    assert len(created[0].code) == 4
    assert created[0].reachable
    assert created[0].vendor.phone == "+15555552001"
    assert (
        await count(db, "SELECT count(*) FROM vendor_offers WHERE request_id = $1", uuid.UUID(rid))
        == 1
    )

    window = TimeWindow(T0 + timedelta(days=1), T0 + timedelta(days=1, hours=4))
    spec = m.PromptSpec(
        PORTFOLIO_ID,
        rid,
        wid,
        "offer.r1.0",
        "vendor_offer",
        created[0].vendor,
        T0 + timedelta(hours=2),
        code=created[0].code,
        options=[window],
    )
    prompt_ids = [await run(acts.issue_prompt, spec) for _ in range(2)]
    assert prompt_ids[0] == prompt_ids[1]
    assert prompt_ids[0] is not None
    async with db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT options, code FROM pending_prompts WHERE id = $1", uuid.UUID(prompt_ids[0])
        )
    assert row["code"] == created[0].code
    assert row["options"] == [
        {"label": "1", "start": window.start.isoformat(), "end": window.end.isoformat()}
    ]
    withdraw = m.WithdrawPrompts(rid, T0, "test", [prompt_ids[0]])
    assert await run(acts.withdraw_prompts, withdraw) == 1
    assert await run(acts.withdraw_prompts, withdraw) == 0

    close = m.OfferClose(created[0].offer_id, "accepted", T0, {"accepted": True})
    await run(acts.expire_offer, close)
    await run(acts.expire_offer, replace(close, status="expired"))
    async with db.acquire() as conn:
        assert (
            await conn.fetchval(
                "SELECT status FROM vendor_offers WHERE id = $1", uuid.UUID(created[0].offer_id)
            )
            == "accepted"
        )

    sr = m.PmsServiceRequest(
        wid, "service_request", "pms:unit:501", "pms:property:200", "t", "d", "plumbing", "routine"
    )
    results = [await run(acts.pms_create_service_request, sr) for _ in range(2)]
    assert results[0] == results[1]
    assert pms.create_calls == 1
    update = m.PmsUpdate(wid, "close", "service_request", str(results[0].ref), status="completed")
    for _ in range(2):
        await run(acts.pms_update, update)
    assert len(pms.updates) == 1


async def test_quiet_hours_defer_only_non_urgent_messages(db: Database) -> None:
    acts = activities(db)
    rid = str(uuid.uuid4())
    await run(acts.project, projection(rid))
    chicago = ZoneInfo("America/Chicago")
    at = datetime(2026, 12, 1, 22, 30, tzinfo=chicago)
    batch = m.MessageBatch(
        PORTFOLIO_ID, rid, workflow_id_for(rid), at, "America/Chicago", "21:00-24:00",
        [m.OutboundMessage("slot_prompt", "s", "sms", "+15555550142", "pick a time"),
         m.OutboundMessage("emergency_guidance", "s", "sms", "+15555550142", "leave", urgent=True)],
    )  # fmt: skip
    await run(acts.enqueue_messages, batch)
    async with db.acquire() as conn:
        rows = {
            r["urgent"]: r
            for r in await conn.fetch("SELECT urgent, not_before, created_at FROM outbox")
        }
    assert rows[False]["not_before"] == datetime(2026, 12, 2, 0, 0, tzinfo=chicago)
    assert rows[True]["not_before"] == rows[True]["created_at"]  # urgent: not deferred


async def test_concurrent_reports_for_one_unit_leave_one_open_request(db: Database) -> None:
    acts = activities(db)
    pairs = []
    for i in range(8):
        unit = f"pms:unit:{700 + i}"
        a, b = str(uuid.uuid4()), str(uuid.uuid4())
        for rid in (a, b):
            await run(acts.project, projection(rid, unit=unit))
        pairs.append((unit, a, b))
    categories = ["plumbing", "water_leak"]
    checks = [
        run(
            acts.detect_duplicate,
            m.DuplicateCheck(projection(rid, unit=unit, entries=[]), categories),
        )
        for unit, a, b in pairs
        for rid in (a, b)
    ]
    results = await asyncio.gather(*checks)
    for i, (_unit, a, b) in enumerate(pairs):
        first, second = results[2 * i], results[2 * i + 1]
        found = [r for r in (first, second) if r is not None]
        assert len(found) == 1, (first, second)
        winner = a if first is None else b
        assert found[0].request_id == winner


async def test_more_severe_report_is_not_merged_into_a_routine_one(db: Database) -> None:
    acts = activities(db)
    routine, urgent = str(uuid.uuid4()), str(uuid.uuid4())
    assert (
        await run(
            acts.detect_duplicate, m.DuplicateCheck(projection(routine, entries=[]), ["plumbing"])
        )
        is None
    )
    check = m.DuplicateCheck(projection(urgent, severity="urgent", entries=[]), ["plumbing"])
    assert await run(acts.detect_duplicate, check) is None
    third = str(uuid.uuid4())
    found = await run(
        acts.detect_duplicate, m.DuplicateCheck(projection(third, entries=[]), ["plumbing"])
    )
    assert found is not None
    assert found.request_id == urgent  # most severe open request wins


async def test_pms_create_reconciles_after_crash_between_create_and_record(db: Database) -> None:
    pms = FakePMS()
    acts = activities(db, pms)
    wid = workflow_id_for(str(uuid.uuid4()))
    sr = m.PmsServiceRequest(
        wid, "service_request", "pms:unit:501", "pms:property:200", "t", "d", "plumbing", "routine"
    )
    key = derive_key("pms", wid, "service_request")
    # A previous attempt created the record at the PMS, then crashed holding the lock.
    pms.created[key] = pms.created.get(key) or await pms._create(key, "task")
    async with db.transaction() as conn:
        began = await idempotency.begin(
            conn, "pms", key, request_hash(dataclasses.asdict(sr)), lock_for=timedelta(0)
        )
    assert began.state is idempotency.BeginState.NEW
    result = await run(acts.pms_create_service_request, sr)
    assert result.ref == str(pms.created[key])
    assert len(pms.created) == 1


async def test_load_policy_is_cached_per_version(db: Database) -> None:
    source = CountingPolicies(DatabasePolicySource(db))
    acts = MaintenanceActivities(db, policies=source, pms=None, classifier=None)
    first = await run(acts.load_policy, m.LoadPolicyInput(PORTFOLIO_ID, 1))
    second = await run(acts.load_policy, m.LoadPolicyInput(PORTFOLIO_ID, 1))
    assert first == second
    assert source.calls == 1
    assert Policy.model_validate(first).metadata.portfolio == "example-portfolio"


@pytest.mark.parametrize(
    "outcome",
    [
        CapabilityUnavailable("dialogue", "no model configured"),
        ProviderError("anthropic", "overloaded", status=529, retryable=True),
        IssueClassification(IssueCategory.GAS, Severity.EMERGENCY, "smell", "test-model"),
    ],
)
async def test_classify_issue_maps_result_and_returns_none_on_failure(
    db: Database, outcome: Any
) -> None:
    acts = activities(db, classifier=ScriptedClassifier(outcome))
    result = await run(acts.classify_issue, m.ClassifyInput("odd smell", "other"))
    if isinstance(outcome, Exception):
        assert result is None
    else:
        assert result == m.ClassifyResult("gas", "emergency", "smell", "test-model")


async def test_lifecycle_on_real_activities_reaches_closed(db: Database) -> None:
    pms = FakePMS()
    for i, ref in enumerate(("pms:vendor:2001", "pms:vendor:2002", "pms:vendor:2003")):
        pms.add_vendor(ref, f"+1555555300{i}")
    acts = activities(db, pms)
    async with (
        time_skipping_env() as env,
        build_worker(env.client, acts, task_queue="relay-pg-e2e"),
    ):
        gateway = TemporalWorkflowGateway(env.client, task_queue="relay-pg-e2e")
        inp = make_input("Kitchen sink drain is clogged")
        rid = inp.request_id
        assert (await gateway.report_issue(inp)).started
        assert not (await gateway.report_issue(inp)).started  # idempotent report

        async def fetchrow(sql: str, *args: Any) -> Any:
            for _ in range(400):
                async with db.acquire() as conn:
                    row = await conn.fetchrow(sql, *args)
                if row is not None:
                    return row
                await asyncio.sleep(0.05)
            raise AssertionError(f"no row for {sql}")

        offer = await fetchrow(
            "SELECT id, vendor_ref FROM vendor_offers WHERE request_id = $1", uuid.UUID(rid)
        )
        prompt = await fetchrow(
            "SELECT options FROM pending_prompts WHERE request_id = $1 AND kind = 'vendor_offer'",
            uuid.UUID(rid),
        )
        window = TimeWindow(
            datetime.fromisoformat(prompt["options"][0]["start"]),
            datetime.fromisoformat(prompt["options"][0]["end"]),
        )
        await gateway.contractor_response(
            rid, ContractorResponse("r1", str(offer["id"]), offer["vendor_ref"], True, T0, [window])
        )
        slot = await fetchrow(
            "SELECT id FROM pending_prompts WHERE request_id = $1 AND kind = 'slot_selection'",
            uuid.UUID(rid),
        )
        await gateway.slot_selected(rid, SlotSelection("s1", str(slot["id"]), 0, T0))
        await fetchrow(
            "SELECT 1 FROM maintenance_requests WHERE id = $1 AND stage = 'scheduled'",
            uuid.UUID(rid),
        )
        await gateway.completion_reported(
            rid, CompletionReport("c1", ActorRef("vendor", offer["vendor_ref"]), T0)
        )
        await fetchrow(
            "SELECT 1 FROM pending_prompts WHERE request_id = $1 AND kind = 'verification'",
            uuid.UUID(rid),
        )
        await gateway.verification_response(rid, VerificationResponse("v1", True, T0))
        assert await env.client.get_workflow_handle(workflow_id_for(rid)).result() == "closed"

    async with db.acquire() as conn:
        req = await conn.fetchrow(
            "SELECT * FROM maintenance_requests WHERE id = $1", uuid.UUID(rid)
        )
        assert req["stage"] == "closed"
        assert req["closed_at"] is not None
        assert req["assigned_vendor_ref"] == "pms:vendor:2001"
        assert req["pms_service_request_ref"] == "pms:task:1"
        kinds = [
            r["kind"]
            for r in await conn.fetch(
                "SELECT kind FROM decisions WHERE request_id = $1 ORDER BY decided_at",
                uuid.UUID(rid),
            )
        ]
        assert kinds == ["completion", "verification"]
        open_prompts = await conn.fetchval(
            "SELECT count(*) FROM pending_prompts WHERE request_id = $1 AND resolved_at IS NULL",
            uuid.UUID(rid),
        )
        assert open_prompts == 0
        assert (
            await conn.fetchval("SELECT status FROM vendor_offers WHERE id = $1", offer["id"])
            == "accepted"
        )
        outbox = await conn.fetch(
            "SELECT idempotency_key, channel FROM outbox WHERE request_id = $1", uuid.UUID(rid)
        )
        assert len(outbox) >= 6
        assert all(
            r["idempotency_key"].count("/") >= 4 or r["idempotency_key"].count("sha256")
            for r in outbox
        )
        timeline = await conn.fetchval(
            "SELECT count(*) FROM request_timeline WHERE request_id = $1", uuid.UUID(rid)
        )
        assert timeline >= 8
        party = await conn.fetchval(
            "SELECT kind FROM parties WHERE external_ref = 'pms:vendor:2001'"
        )
        assert party == "vendor"
    assert pms.create_calls == 2  # one service request, one work order
