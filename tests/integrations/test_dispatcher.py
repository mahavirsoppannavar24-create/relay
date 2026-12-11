"""Outbox dispatcher against PostgreSQL: claiming, fencing, retries, ambiguity handling."""

from __future__ import annotations

import asyncio
import json
import random
import uuid
from collections import Counter
from dataclasses import replace
from datetime import timedelta

import asyncpg
import pytest

from relay.domain.enums import OutboxChannel
from relay.domain.errors import CapabilityUnavailable, ProviderError, RateLimited
from relay.integrations.delivery.dispatcher import (
    DispatcherConfig,
    OutboxDispatcher,
    backoff_delay,
    status_callback_url,
)
from relay.integrations.delivery.protocol import DeliveryReceipt, OutboxItem
from relay.storage.db import Database
from relay.storage.notify import CHANGES_CHANNEL, decode_change
from tests.integrations.conftest import (
    FakeClock,
    ScriptedDeliverer,
    ambiguous,
    enqueue_email,
    enqueue_page,
    enqueue_sms,
    outbox_row,
    permanent,
    retryable,
)

pytestmark = pytest.mark.postgres

CFG = DispatcherConfig(
    lease_s=60,
    deliver_timeout_s=30,
    reconcile_timeout_s=10,
    reconcile_delay_s=20,
    reconcile_interval_s=60,
    reconcile_window_s=600,
    backoff_base_s=5,
    backoff_cap_s=300,
)


def make(
    db: Database,
    deliverer: ScriptedDeliverer,
    clock: FakeClock,
    *,
    name: str = "w",
    config: DispatcherConfig = CFG,
    extra: dict[OutboxChannel, ScriptedDeliverer] | None = None,
) -> OutboxDispatcher:
    deliverers = {deliverer.channel: deliverer, **(extra or {})}
    return OutboxDispatcher(
        db,
        deliverers,
        worker_id=name,
        config=config,
        clock=clock,
        public_base_url="https://relay.example.com",
        rng=random.Random(7),
    )


async def test_concurrent_dispatchers_never_deliver_a_row_twice(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    ids = {await enqueue_sms(db, portfolio_id, f"k{i}") for i in range(120)}
    clock = FakeClock()
    deliverers = [ScriptedDeliverer(delay_s=0.001) for _ in range(3)]
    dispatchers = [
        make(db, d, clock, name=f"w{i}", config=replace(CFG, batch_size=7))
        for i, d in enumerate(deliverers)
    ]

    async def drain(d: OutboxDispatcher) -> None:
        claimed = 1
        while claimed:
            claimed = (await d.run_once()).claimed

    await asyncio.gather(*(drain(d) for d in dispatchers))

    delivered = Counter(item.id for d in deliverers for item in d.calls)
    assert set(delivered) == ids
    assert max(delivered.values()) == 1
    assert all(len(d.calls) > 0 for d in deliverers), "work should have been shared"
    async with db.acquire() as conn:
        statuses = await conn.fetch("SELECT status, count(*) AS n FROM outbox GROUP BY status")
    assert {r["status"]: r["n"] for r in statuses} == {"sent": 120}


async def test_success_records_provider_id_and_status_callback_url(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    deliverer = ScriptedDeliverer(
        outcomes=[DeliveryReceipt(provider="twilio", provider_message_id="SM123")]
    )
    stats = await make(db, deliverer, FakeClock()).run_once()
    assert stats.outcomes == {"sent": 1}
    assert deliverer.calls[0].status_callback_url == status_callback_url(
        "https://relay.example.com", oid
    )
    assert deliverer.calls[0].attempts == 1
    row = await outbox_row(db, oid)
    assert (row["status"], row["provider"], row["provider_message_id"]) == (
        "sent",
        "twilio",
        "SM123",
    )
    assert row["lease_owner"] is None


async def test_urgent_rows_are_claimed_first(db: Database, portfolio_id: uuid.UUID) -> None:
    for i in range(3):
        await enqueue_sms(db, portfolio_id, f"normal{i}")
    urgent = await enqueue_sms(db, portfolio_id, "urgent", urgent=True)
    claimed = await make(db, ScriptedDeliverer(), FakeClock()).claim(limit=1)
    assert [c.item.id for c in claimed] == [urgent]


def test_backoff_schedule_is_exponential_jittered_and_capped() -> None:
    rng = random.Random(1)
    for attempts in range(1, 12):
        step = min(300.0, 5.0 * 2 ** (attempts - 1))
        for _ in range(50):
            delay = backoff_delay(attempts, base_s=5, cap_s=300, rng=rng)
            assert step / 2 <= delay <= step


async def test_retryable_failures_back_off_then_dead_letter(
    db: Database, portfolio_id: uuid.UUID, pg_url: str
) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    async with db.transaction() as conn:
        await conn.execute("UPDATE outbox SET max_attempts = 4 WHERE id = $1", oid)
    clock = FakeClock()
    deliverer = ScriptedDeliverer(outcomes=[retryable() for _ in range(10)])
    dispatcher = make(db, deliverer, clock)
    listener = await asyncpg.connect(pg_url)
    notes: list[str] = []
    await listener.add_listener(CHANGES_CHANNEL, lambda *args: notes.append(args[3]))
    try:
        for attempt in range(1, 5):
            stats = await dispatcher.run_once()
            assert stats.claimed == 1
            row = await outbox_row(db, oid)
            assert row["attempts"] == attempt
            if attempt < 4:
                assert row["status"] == "pending"
                waited = (row["next_attempt_at"] - clock.now()).total_seconds()
                step = 5.0 * 2 ** (attempt - 1)
                assert step / 2 <= waited <= step
                # Not eligible before the backoff elapses.
                assert (await dispatcher.run_once()).claimed == 0
                clock.advance(waited + 0.001)
        row = await outbox_row(db, oid)
        assert row["status"] == "dead"
        assert "HTTP 503" in row["last_error"]
        await asyncio.sleep(0.05)
    finally:
        await listener.close()
    changes = [decode_change(n) for n in notes]
    assert [(c.entity_id, c.detail["status"]) for c in changes] == [(str(oid), "dead")]


async def test_rate_limit_retry_after_is_honoured(db: Database, portfolio_id: uuid.UUID) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    clock = FakeClock()
    deliverer = ScriptedDeliverer(outcomes=[RateLimited("scripted", "HTTP 429", retry_after_s=120)])
    await make(db, deliverer, clock).run_once()
    row = await outbox_row(db, oid)
    assert row["status"] == "pending"
    assert (row["next_attempt_at"] - clock.now()).total_seconds() >= 120


async def test_permanent_rejection_is_dead_without_retry(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    deliverer = ScriptedDeliverer(outcomes=[permanent()])
    dispatcher = make(db, deliverer, FakeClock())
    await dispatcher.run_once()
    row = await outbox_row(db, oid)
    assert row["status"] == "dead"
    assert row["attempts"] == 1
    assert "21211" in row["last_error"]
    assert (await dispatcher.run_once()).claimed == 0


async def test_ambiguous_send_is_reconciled_before_any_retry(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    clock = FakeClock()
    deliverer = ScriptedDeliverer(
        outcomes=[ambiguous()],
        lookups=[None, None, None],
    )
    dispatcher = make(db, deliverer, clock)
    await dispatcher.run_once()
    row = await outbox_row(db, oid)
    assert row["status"] == "unknown"
    unknown_since = row["unknown_since"]
    assert unknown_since is not None

    # Inside the reconcile window "not found" is not evidence; nothing is re-sent.
    for _ in range(3):
        clock.advance(CFG.reconcile_interval_s)
        await dispatcher.run_once()
        row = await outbox_row(db, oid)
        assert row["status"] == "unknown"
        assert row["unknown_since"] == unknown_since
    assert len(deliverer.calls) == 1
    assert len(deliverer.lookup_calls) == 3

    # Another writer touching the row (a status callback recording evidence) does not move
    # the start of the window.
    async with db.acquire() as conn:
        await conn.execute(
            "UPDATE outbox SET updated_at = $2 WHERE id = $1",
            oid,
            clock.now() + timedelta(days=1),
        )

    # After the window, verified absence allows exactly one new attempt.
    deliverer.lookups.append(None)
    clock.advance(CFG.reconcile_window_s)
    await dispatcher.run_once()
    row = await outbox_row(db, oid)
    assert row["status"] == "sent"
    assert row["unknown_since"] is None
    assert len(deliverer.calls) == 2
    assert row["attempts"] == 2


async def test_ambiguous_send_found_at_provider_becomes_sent(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    clock = FakeClock()
    deliverer = ScriptedDeliverer(
        outcomes=[ambiguous()],
        lookups=[DeliveryReceipt(provider="scripted", provider_message_id="SM-found")],
    )
    dispatcher = make(db, deliverer, clock)
    await dispatcher.run_once()
    clock.advance(CFG.reconcile_delay_s)
    stats = await dispatcher.run_once()
    assert stats.outcomes.get("reconcile:found") == 1
    row = await outbox_row(db, oid)
    assert (row["status"], row["provider_message_id"]) == ("sent", "SM-found")
    assert len(deliverer.calls) == 1


async def test_receipt_owned_by_another_row_is_not_evidence(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    other = await enqueue_sms(db, portfolio_id, "other")
    oid = await enqueue_sms(db, portfolio_id, "k1")
    clock = FakeClock()

    def by_row(item: OutboxItem) -> DeliveryReceipt | ProviderError:
        # Both rows are delivered concurrently, so the outcome is keyed by row, not call order.
        if item.id == other:
            return DeliveryReceipt(provider="scripted", provider_message_id="SM-1")
        return ambiguous()

    deliverer = ScriptedDeliverer(outcomes=[by_row, by_row])
    dispatcher = make(db, deliverer, clock)
    await dispatcher.run_once()
    assert (await outbox_row(db, other))["provider_message_id"] == "SM-1"
    assert (await outbox_row(db, oid))["status"] == "unknown"
    deliverer.lookups.append(DeliveryReceipt(provider="scripted", provider_message_id="SM-1"))
    clock.advance(CFG.reconcile_delay_s)
    await dispatcher.run_once()
    row = await outbox_row(db, oid)
    assert row["status"] == "unknown"
    assert row["provider_message_id"] is None


async def test_unverifiable_provider_resends_once_then_dead_letters(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    clock = FakeClock()
    deliverer = ScriptedDeliverer(outcomes=[ambiguous(), ambiguous()])
    dispatcher = make(db, deliverer, clock)
    await dispatcher.run_once()  # attempt 1 ambiguous; lookups raise CapabilityUnavailable
    clock.advance(CFG.reconcile_delay_s)
    await dispatcher.run_once()
    assert (await outbox_row(db, oid))["status"] == "unknown"  # waits out the window
    clock.advance(CFG.reconcile_window_s)
    await dispatcher.run_once()  # resend once (attempt 2) -> ambiguous again
    row = await outbox_row(db, oid)
    assert row["status"] == "unknown"
    assert row["duplicate_risk"] is True
    assert len(deliverer.calls) == 2
    clock.advance(CFG.reconcile_window_s + CFG.reconcile_delay_s)
    await dispatcher.run_once()
    row = await outbox_row(db, oid)
    assert row["status"] == "dead"
    assert row["duplicate_risk"] is True
    assert row["unknown_since"] is None
    assert len(deliverer.calls) == 2


async def test_unverifiable_policy_dead_never_resends(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    clock = FakeClock()
    deliverer = ScriptedDeliverer(outcomes=[ambiguous()])
    config = replace(CFG, unverifiable="dead")
    dispatcher = make(db, deliverer, clock, config=config)
    await dispatcher.run_once()
    clock.advance(CFG.reconcile_window_s + CFG.reconcile_delay_s)
    await dispatcher.run_once()
    assert (await outbox_row(db, oid))["status"] == "dead"
    assert len(deliverer.calls) == 1


async def test_provider_unreachable_for_the_window_dead_letters(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    clock = FakeClock()
    deliverer = ScriptedDeliverer(outcomes=[ambiguous()], lookups=[retryable("down")] * 3)
    dispatcher = make(db, deliverer, clock)
    await dispatcher.run_once()
    clock.advance(CFG.reconcile_delay_s)
    await dispatcher.run_once()
    assert (await outbox_row(db, oid))["status"] == "unknown"
    clock.advance(CFG.reconcile_window_s)
    await dispatcher.run_once()
    row = await outbox_row(db, oid)
    assert row["status"] == "dead"
    assert "unreachable" in row["last_error"]
    assert len(deliverer.calls) == 1


async def test_idempotent_provider_retries_ambiguous_sends_immediately(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    oid = await enqueue_page(db, portfolio_id, "page-1")
    clock = FakeClock()
    pager = ScriptedDeliverer(
        channel=OutboxChannel.PAGE, idempotent_retries=True, outcomes=[ambiguous()]
    )
    dispatcher = make(db, pager, clock)
    await dispatcher.run_once()
    assert (await outbox_row(db, oid))["status"] == "unknown"
    await dispatcher.run_once()  # reconcile -> pending (no lookup), then claimed again
    assert pager.lookup_calls == []
    clock.advance(CFG.backoff_base_s)
    await dispatcher.run_once()
    assert (await outbox_row(db, oid))["status"] == "sent"
    assert len(pager.calls) == 2


async def test_expired_lease_becomes_unknown_then_reconciles(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    clock = FakeClock()
    crashed = make(db, ScriptedDeliverer(), clock, name="crashed")
    claimed = await crashed.claim()
    assert [c.item.id for c in claimed] == [oid]
    # The holder "crashes": it never completes. Another worker takes over after the lease.
    deliverer = ScriptedDeliverer(
        lookups=[DeliveryReceipt(provider="scripted", provider_message_id="SM-crash")]
    )
    survivor = make(db, deliverer, clock, name="survivor")
    assert (await survivor.run_once()).reaped == 0
    clock.advance(CFG.lease_s + 1)
    stats = await survivor.run_once()
    assert stats.reaped == 1
    row = await outbox_row(db, oid)
    assert row["status"] == "unknown"
    assert "expired" in row["last_error"]
    assert deliverer.calls == []
    clock.advance(CFG.reconcile_delay_s)
    await survivor.run_once()
    row = await outbox_row(db, oid)
    assert (row["status"], row["provider_message_id"]) == ("sent", "SM-crash")
    assert deliverer.calls == []


async def test_stale_completion_is_fenced(db: Database, portfolio_id: uuid.UUID) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    clock = FakeClock()
    slow = make(db, ScriptedDeliverer(), clock, name="slow")
    [stale] = await slow.claim()
    clock.advance(CFG.lease_s + 1)
    fresh_deliverer = ScriptedDeliverer(lookups=[None])
    fresh = make(db, fresh_deliverer, clock, name="fresh")
    await fresh.run_once()  # reaps to unknown
    clock.advance(CFG.reconcile_window_s)
    await fresh.run_once()  # absence confirmed -> pending -> claimed (attempt 2) -> sent
    row = await outbox_row(db, oid)
    assert (row["status"], row["attempts"]) == ("sent", 2)

    # The stale holder now reports a failure for attempt 1: it must change nothing.
    assert await slow._on_retryable(stale, "late failure", None) == "fenced"
    assert await slow._on_ambiguous(stale, "late timeout") == "fenced"
    row = await outbox_row(db, oid)
    assert (row["status"], row["attempts"], row["last_error"]) == ("sent", 2, None)


async def test_late_receipt_resolves_an_unknown_row(db: Database, portfolio_id: uuid.UUID) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    clock = FakeClock()
    slow = make(db, ScriptedDeliverer(), clock, name="slow")
    [stale] = await slow.claim()
    clock.advance(CFG.lease_s + 1)
    await make(db, ScriptedDeliverer(), clock, name="reaper").reap_expired_leases()
    assert (await outbox_row(db, oid))["status"] == "unknown"
    receipt = DeliveryReceipt(provider="scripted", provider_message_id="SM-late")
    assert await slow._on_success(stale, receipt) == "sent"
    row = await outbox_row(db, oid)
    assert (row["status"], row["provider_message_id"]) == ("sent", "SM-late")


async def test_invalid_payload_is_dead_lettered(db: Database, portfolio_id: uuid.UUID) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    async with db.transaction() as conn:
        await conn.execute(
            "UPDATE outbox SET payload = $2 WHERE id = $1", oid, json.loads('{"to": "nope"}')
        )
    deliverer = ScriptedDeliverer()
    stats = await make(db, deliverer, FakeClock()).run_once()
    assert stats.claimed == 0
    assert deliverer.calls == []
    row = await outbox_row(db, oid)
    assert row["status"] == "dead"
    assert "payload invalid" in row["last_error"]


async def test_rows_for_channels_without_a_deliverer_are_left_alone(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    page = await enqueue_page(db, portfolio_id, "page")
    stats = await make(db, ScriptedDeliverer(), FakeClock()).run_once()
    assert stats.claimed == 0
    assert (await outbox_row(db, page))["status"] == "pending"


async def test_deliver_timeout_is_ambiguous(db: Database, portfolio_id: uuid.UUID) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    config = replace(CFG, deliver_timeout_s=0.05)
    deliverer = ScriptedDeliverer(delay_s=1.0)
    await make(db, deliverer, FakeClock(), config=config).run_once()
    row = await outbox_row(db, oid)
    assert row["status"] == "unknown"
    assert "exceeded" in row["last_error"]


async def test_capability_unavailable_during_delivery_is_retried(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    deliverer = ScriptedDeliverer(outcomes=[CapabilityUnavailable("messaging.sms", "missing")])
    await make(db, deliverer, FakeClock()).run_once()
    assert (await outbox_row(db, oid))["status"] == "pending"


async def test_run_forever_stops_on_event(db: Database, portfolio_id: uuid.UUID) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    config = replace(CFG, poll_interval_s=0.01)
    dispatcher = make(db, ScriptedDeliverer(), FakeClock(), config=config)
    stop = asyncio.Event()
    task = asyncio.create_task(dispatcher.run_forever(stop))
    for _ in range(200):
        if (await outbox_row(db, oid))["status"] == "sent":
            break
        await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, timeout=2)
    assert (await outbox_row(db, oid))["status"] == "sent"


async def wait_for_status(
    db: Database, oid: uuid.UUID, status: str, *, within_s: float
) -> float | None:
    """Seconds until the row reached ``status``; ``None`` if it did not within ``within_s``."""
    loop = asyncio.get_running_loop()
    start = loop.time()
    while loop.time() - start < within_s:
        if (await outbox_row(db, oid))["status"] == status:
            return loop.time() - start
        await asyncio.sleep(0.01)
    return None


async def mark_unknown(db: Database, oid: uuid.UUID) -> None:
    async with db.transaction() as conn:
        await conn.execute(
            "UPDATE outbox SET status = 'unknown', attempts = 1, unknown_since = now(),"
            " next_attempt_at = now() - interval '1 second' WHERE id = $1",
            oid,
        )


async def test_hung_reconciliation_does_not_delay_urgent_pages(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    """Regression: reconciliation of ambiguous SMS against a degraded provider ran before
    every claim, one lookup after another, so a page waited up to batch x timeout."""
    sms = ScriptedDeliverer(lookup_delay_s=2.0)
    pager = ScriptedDeliverer(channel=OutboxChannel.PAGE, provider="pager", idempotent_retries=True)
    unknown = [await enqueue_sms(db, portfolio_id, f"amb{i}") for i in range(5)]
    for oid in unknown:
        await mark_unknown(db, oid)
    dispatcher = make(
        db,
        sms,
        FakeClock(),
        config=replace(CFG, poll_interval_s=0.05),
        extra={pager.channel: pager},
    )
    stop = asyncio.Event()
    task = asyncio.create_task(dispatcher.run_forever(stop))
    try:
        for _ in range(100):  # until the lookups are hanging
            if sms.lookup_calls:
                break
            await asyncio.sleep(0.01)
        page = await enqueue_page(db, portfolio_id, "page-1")
        elapsed = await wait_for_status(db, page, "sent", within_s=1.0)
        assert elapsed is not None, "page was held behind reconciliation"
        # The lookups ran in parallel, not one after another.
        assert len(sms.lookup_calls) == 5
        assert [(await outbox_row(db, oid))["status"] for oid in unknown] == ["unknown"] * 5
    finally:
        stop.set()
        await asyncio.wait_for(task, timeout=10)


async def test_slow_delivery_does_not_hold_back_urgent_claims(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    """Regression: the per-cycle batch barrier made a newly enqueued page wait for the
    slowest delivery of the previous batch; with every general slot busy it must still go
    out through the urgent slots."""
    email = ScriptedDeliverer(channel=OutboxChannel.EMAIL, provider="mail", delay_s=2.0)
    pager = ScriptedDeliverer(channel=OutboxChannel.PAGE, provider="pager", idempotent_retries=True)
    slow = await enqueue_email(db, portfolio_id, "mail-1")
    dispatcher = make(
        db,
        email,
        FakeClock(),
        config=replace(CFG, poll_interval_s=0.05, batch_size=1, urgent_slots=1),
        extra={pager.channel: pager},
    )
    stop = asyncio.Event()
    task = asyncio.create_task(dispatcher.run_forever(stop))
    try:
        for _ in range(100):
            if email.calls:
                break
            await asyncio.sleep(0.01)
        assert email.calls, "e-mail delivery should be in flight"
        page = await enqueue_page(db, portfolio_id, "page-2")
        assert await wait_for_status(db, page, "sent", within_s=1.0) is not None
        assert (await outbox_row(db, slow))["status"] == "in_flight"
    finally:
        stop.set()
        await asyncio.wait_for(task, timeout=10)
    # Stopping waited for the delivery that was already running.
    assert (await outbox_row(db, slow))["status"] == "sent"


def test_config_rejects_unsafe_combinations() -> None:
    with pytest.raises(ValueError, match="deliver_timeout_s"):
        DispatcherConfig(lease_s=10, deliver_timeout_s=10)
    with pytest.raises(ValueError, match="reconcile_window_s"):
        DispatcherConfig(lease_s=100, reconcile_window_s=50)
