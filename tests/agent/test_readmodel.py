from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest

from relay.agent.readmodel import PgAgentReadModel, option_label
from relay.domain.enums import RequestStage, Severity
from relay.storage.db import Connection, Database

pytestmark = pytest.mark.postgres

PORTFOLIO = uuid.UUID("018f0000-0000-7000-8000-000000000001")
TENANT = uuid.UUID("018f0000-0000-7000-8000-0000000000aa")
OTHER = uuid.UUID("018f0000-0000-7000-8000-0000000000bb")


async def _request(
    conn: Connection,
    *,
    party: uuid.UUID | None,
    unit: str,
    stage: str = "scheduling",
    closed: bool = False,
    title: str = "Faucet",
) -> uuid.UUID:
    rid = uuid.uuid4()
    await conn.execute(
        """
        INSERT INTO maintenance_requests (id, portfolio_id, workflow_id, tenant_party_id, unit_ref,
            property_ref, category, severity, stage, title, description, policy_version,
            scheduled_start, closed_at)
        VALUES ($1, $2, $3, $4, $5, 'pms:property:100', 'plumbing', 'routine', $6, $7, 'd', 1,
            $8, $9)
        """,
        rid,
        PORTFOLIO,
        f"maintenance-request/{rid}",
        party,
        unit,
        stage,
        title,
        datetime(2027, 1, 18, 15, tzinfo=UTC) if stage == "scheduled" else None,
        datetime(2027, 1, 1, tzinfo=UTC) if closed else None,
    )
    return rid


async def _prompt(
    conn: Connection, party: uuid.UUID, request_id: uuid.UUID, options: list[object], **kw: object
) -> uuid.UUID:
    pid = uuid.uuid4()
    await conn.execute(
        """
        INSERT INTO pending_prompts (id, portfolio_id, party_id, request_id, kind, options,
            expires_at, resolved_at, idempotency_key)
        VALUES ($1, $2, $3, $4, 'slot_selection', $5, $6, $7, $8)
        """,
        pid,
        PORTFOLIO,
        party,
        request_id,
        options,
        kw.get("expires_at", datetime.now(UTC) + timedelta(days=2)),
        kw.get("resolved_at"),
        f"prompt/{pid}",
    )
    return pid


async def test_open_requests_and_prompts(pg_url: str) -> None:
    db = await Database.connect(pg_url)
    try:
        async with db.transaction() as conn:
            await conn.execute(
                "INSERT INTO portfolios (id, slug, display_name) VALUES ($1, 'example', 'x')",
                PORTFOLIO,
            )
            for party in (TENANT, OTHER):
                await conn.execute(
                    "INSERT INTO parties (id, portfolio_id, kind, display_name) "
                    "VALUES ($1, $2, 'tenant', 'x')",
                    party,
                    PORTFOLIO,
                )
            mine = await _request(conn, party=TENANT, unit="pms:unit:4B", stage="scheduled")
            same_unit = await _request(conn, party=None, unit="pms:unit:4B", title="Door")
            await _request(conn, party=TENANT, unit="pms:unit:4B", stage="closed", closed=True)
            await _request(conn, party=OTHER, unit="pms:unit:9Z")
            await _request(conn, party=TENANT, unit="pms:unit:4B", stage="some_future_stage")
            offered = await _prompt(
                conn,
                TENANT,
                mine,
                [
                    {"label": "Monday morning"},
                    {"start": "2027-01-18T08:00:00-07:00", "end": "2027-01-18T12:00:00-07:00"},
                ],
            )
            await _prompt(conn, TENANT, mine, ["x"], resolved_at=datetime.now(UTC))
            await _prompt(conn, TENANT, mine, ["y"], expires_at=datetime.now(UTC) - timedelta(1))
            await _prompt(conn, OTHER, mine, ["z"])

        reads = PgAgentReadModel(db)
        found = await reads.open_requests(
            portfolio_id=PORTFOLIO, party_id=TENANT, unit_ref="pms:unit:4B"
        )
        assert {r.request_id for r in found} == {mine, same_unit}
        scheduled = next(r for r in found if r.request_id == mine)
        assert scheduled.stage is RequestStage.SCHEDULED
        assert scheduled.severity is Severity.ROUTINE
        assert scheduled.scheduled_start == datetime(2027, 1, 18, 15, tzinfo=UTC)
        assert scheduled.vendor_name is None

        by_party_only = await reads.open_requests(
            portfolio_id=PORTFOLIO, party_id=TENANT, unit_ref=None
        )
        assert {r.request_id for r in by_party_only} == {mine}

        prompts = await reads.open_prompts(portfolio_id=PORTFOLIO, party_id=TENANT)
        assert [p.prompt_id for p in prompts] == [offered]
        assert prompts[0].options == (
            "Monday morning",
            "2027-01-18T08:00:00-07:00 to 2027-01-18T12:00:00-07:00",
        )
    finally:
        await db.close()


def test_option_label() -> None:
    assert option_label({"label": "Tue 8-12", "start": "a"}) == "Tue 8-12"
    assert option_label({"start": "a", "end": "b"}) == "a to b"
    assert option_label("plain") == "plain"
