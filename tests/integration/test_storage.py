"""Shared storage primitives against a real PostgreSQL database."""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import asyncpg
import pytest

from relay.domain.enums import Channel, OutboxChannel, Severity
from relay.domain.errors import IdempotencyConflict, PolicyInvalid
from relay.integrations.delivery.protocol import NewOutboxMessage, PagePayload, SmsPayload
from relay.policy import store as policy_store
from relay.storage import idempotency
from relay.storage.db import connect_single
from relay.storage.dedupe import first_delivery
from relay.storage.inbox import InboundMessage, record_inbound
from relay.storage.migrate import (
    MigrationError,
    applied_versions,
    apply_migrations,
    discover_migrations,
    grant_runtime_role,
)
from relay.storage.notify import (
    CHANGES_CHANNEL,
    Change,
    ChangeKind,
    decode_change,
    notify_change,
)
from relay.storage.outbox import enqueue

pytestmark = pytest.mark.postgres

EXAMPLE = Path(__file__).resolve().parents[2] / "examples" / "policy" / "portfolio.example.yaml"


@pytest.fixture
async def conn(pg_url: str) -> AsyncIterator[Any]:
    connection = await connect_single(pg_url)
    try:
        yield connection
    finally:
        await connection.close()


@pytest.fixture
async def portfolio_id(conn: Any) -> uuid.UUID:
    pid = uuid.uuid4()
    await conn.execute(
        "INSERT INTO portfolios (id, slug, display_name) VALUES ($1, 'example-portfolio', 'Ex')",
        pid,
    )
    return pid


async def test_migrations_are_recorded_and_idempotent(conn: Any) -> None:
    expected = {m.version for m in discover_migrations()}
    assert set(await applied_versions(conn)) == expected
    assert await apply_migrations(conn) == []


async def test_event_log_and_audit_log_are_append_only(conn: Any, portfolio_id: uuid.UUID) -> None:
    await conn.execute(
        "INSERT INTO audit_log (portfolio_id, actor_kind, actor_id, action, target_kind, "
        "target_id) VALUES ($1, 'system', 'test', 'created', 'portfolio', $2)",
        portfolio_id,
        str(portfolio_id),
    )
    with pytest.raises(asyncpg.PostgresError, match="append-only"):
        await conn.execute("UPDATE audit_log SET action = 'edited'")
    with pytest.raises(asyncpg.PostgresError, match="append-only"):
        await conn.execute("DELETE FROM audit_log")


async def _decision(conn: Any, portfolio_id: uuid.UUID) -> uuid.UUID:
    request_id = uuid.uuid4()
    await conn.execute(
        """
        INSERT INTO maintenance_requests (id, portfolio_id, workflow_id, unit_ref, property_ref,
                                          category, severity, stage, title, description,
                                          policy_version)
        VALUES ($1, $2, $3, 'u', 'p', 'plumbing', 'routine', 'triage', 't', 'd', 1)
        """,
        request_id,
        portfolio_id,
        f"maintenance-request/{request_id}",
    )
    await conn.execute(
        """
        INSERT INTO decisions (id, request_id, command_id, kind, outcome, actor_kind, actor_id,
                               actor_name, decided_at)
        VALUES ($1, $2, 'cmd-1', 'approval', 'approved', 'user', 'u1', 'Approver', now())
        """,
        uuid.uuid4(),
        request_id,
    )
    return request_id


async def test_decisions_are_append_only_and_no_record_can_be_truncated(
    conn: Any, portfolio_id: uuid.UUID
) -> None:
    """Row triggers do not fire on TRUNCATE; statement triggers close that gap, and the
    record of human decisions is as protected as the event and audit logs."""
    await _decision(conn, portfolio_id)
    with pytest.raises(asyncpg.PostgresError, match="append-only"):
        await conn.execute("UPDATE decisions SET outcome = 'rejected'")
    with pytest.raises(asyncpg.PostgresError, match="append-only"):
        await conn.execute("DELETE FROM decisions")
    for table in ("decisions", "audit_log", "conversation_events"):
        with pytest.raises(asyncpg.PostgresError, match="append-only"):
            await conn.execute(f"TRUNCATE {table} CASCADE")
    assert await conn.fetchval("SELECT outcome FROM decisions") == "approved"


async def test_runtime_role_cannot_rewrite_or_bypass_the_append_only_records(
    conn: Any, pg_url: str, portfolio_id: uuid.UUID
) -> None:
    """The application role owns no table: it cannot disable the triggers, truncate, or
    update and delete append-only rows, while ordinary reads and writes work."""
    role = f"relay_test_rt_{uuid.uuid4().hex[:12]}"
    request_id = await _decision(conn, portfolio_id)
    try:
        assert await grant_runtime_role(conn, role, password="test-only-password")
        # Re-running (after a later migration) updates the role instead of failing.
        assert not await grant_runtime_role(conn, role, password=None)
        app = await asyncpg.connect(pg_url, user=role)
        try:
            await app.execute(
                "INSERT INTO audit_log (portfolio_id, actor_kind, actor_id, action, "
                "target_kind, target_id) VALUES ($1, 'system', 'app', 'x', 'portfolio', 'p')",
                portfolio_id,
            )
            await app.execute(
                "UPDATE maintenance_requests SET stage = 'closed' WHERE id = $1", request_id
            )
            assert await app.fetchval("SELECT count(*) FROM decisions") == 1
            forbidden = [
                "UPDATE decisions SET outcome = 'rejected'",
                "DELETE FROM audit_log",
                "UPDATE conversation_events SET kind = 'x'",
                "TRUNCATE audit_log",
                "ALTER TABLE decisions DISABLE TRIGGER decisions_append_only",
                "ALTER TABLE audit_log DISABLE TRIGGER ALL",
                "DELETE FROM schema_migrations",
            ]
            for statement in forbidden:
                with pytest.raises(asyncpg.InsufficientPrivilegeError):
                    await app.execute(statement)
        finally:
            await app.close()
        owner = await conn.fetchval("SELECT current_user")
        with pytest.raises(MigrationError, match="owns the schema"):
            await grant_runtime_role(conn, owner, password=None)
    finally:
        await conn.execute(f"DROP OWNED BY {role}")
        await conn.execute(f"DROP ROLE IF EXISTS {role}")


async def test_outbox_enqueue_is_idempotent(conn: Any, portfolio_id: uuid.UUID) -> None:
    message = NewOutboxMessage(
        portfolio_id=portfolio_id,
        idempotency_key="outbox.sms/test/1",
        channel=OutboxChannel.SMS,
        recipient="+15555550100",
        payload=SmsPayload(to="+15555550100", body="Your request was received."),
    )
    first = await enqueue(conn, message)
    second = await enqueue(conn, message)
    assert first.created
    assert not second.created
    assert first.id == second.id
    assert await conn.fetchval("SELECT count(*) FROM outbox") == 1
    payload = await conn.fetchval("SELECT payload FROM outbox WHERE id = $1", first.id)
    assert payload["body"] == "Your request was received."


def test_outbox_payload_must_match_channel() -> None:
    with pytest.raises(ValueError, match="PagePayload"):
        NewOutboxMessage(
            portfolio_id=uuid.uuid4(),
            idempotency_key="k",
            channel=OutboxChannel.PAGE,
            recipient="on-call-primary",
            payload=SmsPayload(to="+15555550100", body="x"),
        )
    NewOutboxMessage(
        portfolio_id=uuid.uuid4(),
        idempotency_key="k",
        channel=OutboxChannel.PAGE,
        recipient="on-call-primary",
        payload=PagePayload(
            dedup_key="req-1",
            severity=Severity.EMERGENCY,
            summary="Gas odor",
            contact="on-call-primary",
        ),
    )


async def test_inbound_messages_dedupe_by_provider_id(conn: Any, portfolio_id: uuid.UUID) -> None:
    msg = InboundMessage(
        portfolio_id=portfolio_id,
        provider="twilio",
        provider_message_id="SM-test-1",
        channel=Channel.SMS,
        from_address="+15555550100",
        to_address="+15555550199",
        body="2",
    )
    first = await record_inbound(conn, msg)
    again = await record_inbound(conn, msg)
    assert first.created
    assert not again.created
    assert again.id == first.id


async def test_callback_dedupe(conn: Any) -> None:
    assert await first_delivery(conn, "twilio", "status/SM1/delivered")
    assert not await first_delivery(conn, "twilio", "status/SM1/delivered")
    assert await first_delivery(conn, "twilio", "status/SM1/failed")


async def test_idempotency_record_lifecycle(conn: Any) -> None:
    state = await idempotency.begin(conn, "pms.create_work_order", "k1", "hash-a")
    assert state.state is idempotency.BeginState.NEW
    busy = await idempotency.begin(conn, "pms.create_work_order", "k1", "hash-a")
    assert busy.state is idempotency.BeginState.BUSY
    await idempotency.complete(conn, "pms.create_work_order", "k1", {"work_order_id": "42"})
    done = await idempotency.begin(conn, "pms.create_work_order", "k1", "hash-a")
    assert done.state is idempotency.BeginState.COMPLETED
    assert done.response == {"work_order_id": "42"}
    with pytest.raises(IdempotencyConflict):
        await idempotency.begin(conn, "pms.create_work_order", "k1", "hash-b")


async def test_policy_publish_dedupes_and_activates(conn: Any, portfolio_id: uuid.UUID) -> None:
    text = EXAMPLE.read_text()
    async with conn.transaction():
        v1, created = await policy_store.publish(
            conn, portfolio_id, text, published_by="test", activate=True
        )
    assert created
    assert v1.version == 1
    assert v1.is_active
    async with conn.transaction():
        again, created_again = await policy_store.publish(
            conn, portfolio_id, text + "\n# comment only\n", published_by="test", activate=False
        )
    assert not created_again
    assert again.version == 1
    active = await policy_store.get_active(conn, portfolio_id)
    assert active.sha256 == v1.sha256

    wrong = text.replace("portfolio: example-portfolio", "portfolio: another-portfolio")
    with pytest.raises(PolicyInvalid, match=r"metadata\.portfolio"):
        async with conn.transaction():
            await policy_store.publish(
                conn, portfolio_id, wrong, published_by="test", activate=False
            )


async def test_change_notifications_are_delivered_on_commit_only(
    pg_url: str, conn: Any, portfolio_id: uuid.UUID
) -> None:
    listener = await connect_single(pg_url)
    received: asyncio.Queue[str] = asyncio.Queue()
    await listener.add_listener(CHANGES_CHANNEL, lambda *args: received.put_nowait(args[3]))
    try:
        change = Change(ChangeKind.REQUEST, portfolio_id, "req-1", {"stage": "triage"})
        with contextlib.suppress(RuntimeError):
            async with conn.transaction():
                await notify_change(conn, change)
                raise RuntimeError("roll back")
        async with conn.transaction():
            await notify_change(conn, change)
        payload = await asyncio.wait_for(received.get(), timeout=5)
        assert decode_change(payload) == change
        assert received.empty()
    finally:
        await listener.close()
