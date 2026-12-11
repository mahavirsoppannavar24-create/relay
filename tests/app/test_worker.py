"""Worker supervisor: restart with backoff, isolation between loops, clean stop; the
worker process assembled from configuration; structured logging without message bodies."""

from __future__ import annotations

import asyncio
import json
import logging
import random
from datetime import UTC, datetime, timedelta

import pytest

from relay.app import worker as worker_module
from relay.app.telemetry import JsonFormatter
from relay.app.wiring import Overrides
from relay.app.worker import (
    Backoff,
    Loop,
    build_loops,
    coverage_loop,
    inbox_settings,
    run_worker,
    supervise,
)
from relay.config.settings import Settings
from relay.domain.enums import OutboxChannel, Severity
from relay.integrations.delivery.protocol import NewOutboxMessage, PagePayload
from relay.observability import names
from relay.storage.db import Database
from relay.storage.outbox import enqueue
from tests.conversations.support import seed_portfolio

FAST = Backoff(base_s=0.01, max_s=0.05, healthy_after_s=10)


async def test_failing_loop_restarts_with_backoff_without_disturbing_others() -> None:
    stop = asyncio.Event()
    runs = {"flaky": 0, "steady": 0}

    async def flaky(stop: asyncio.Event) -> None:
        runs["flaky"] += 1
        if runs["flaky"] < 4:
            raise ConnectionError("dependency down")
        await stop.wait()

    async def steady(stop: asyncio.Event) -> None:
        runs["steady"] += 1
        await stop.wait()

    task = asyncio.create_task(
        supervise([Loop("flaky", flaky), Loop("steady", steady)], stop, backoff=FAST)
    )
    async with asyncio.timeout(5):
        while runs["flaky"] < 4:  # noqa: ASYNC110 - polls state owned by another task
            await asyncio.sleep(0.01)
    stop.set()
    stats = await asyncio.wait_for(task, 5)
    assert (stats["flaky"].starts, stats["flaky"].failures) == (4, 3)
    assert (stats["steady"].starts, stats["steady"].failures) == (1, 0)


async def test_loop_returning_early_is_restarted_and_stop_interrupts_backoff() -> None:
    stop = asyncio.Event()
    calls = 0

    async def returns(_stop: asyncio.Event) -> None:
        nonlocal calls
        calls += 1

    slow = Backoff(base_s=30, max_s=30)
    task = asyncio.create_task(supervise([Loop("returns", returns)], stop, backoff=slow))
    async with asyncio.timeout(5):
        while calls < 1:  # noqa: ASYNC110 - polls state owned by another task
            await asyncio.sleep(0.01)
    stop.set()  # the loop is sleeping a 15-30 s backoff; stop must cut it short
    stats = await asyncio.wait_for(task, 2)
    assert stats["returns"].failures == 1


def test_inbox_batch_leaves_half_the_pool_for_the_other_loops() -> None:
    assert inbox_settings(10).batch_size == 5
    assert inbox_settings(40).batch_size == 5
    assert inbox_settings(4).batch_size == 2
    assert inbox_settings(1).batch_size == 1


def test_backoff_grows_and_is_capped() -> None:
    b = Backoff(base_s=1, max_s=8)
    rng = random.Random(1)
    delays = [b.delay(n, rng) for n in range(1, 8)]
    assert all(0.5 <= d <= 1.0 for d in delays[:1])
    assert all(d <= 8 for d in delays)
    assert delays[-1] >= 4


@pytest.mark.postgres
async def test_worker_without_optional_capabilities_runs_core_loops(pg_url: str) -> None:
    settings = Settings.model_validate({"database": {"url": pg_url}})
    from relay.app.wiring import build_runtime

    rt = await build_runtime(settings, role="worker", overrides=Overrides())
    try:
        loops, closers = build_loops(rt)
        # No delivery channel is configured: rows would wait forever, so coverage is reported.
        assert [loop.name for loop in loops] == ["delivery-coverage", "inbox", "reaper"]
        assert closers == []
    finally:
        await rt.aclose()

    stop = asyncio.Event()
    task = asyncio.create_task(run_worker(settings, stop, backoff=FAST))
    await asyncio.sleep(0.5)
    assert not task.done()
    stop.set()
    stats = await asyncio.wait_for(task, 10)
    assert {name: s.failures for name, s in stats.items()} == {
        "delivery-coverage": 0,
        "inbox": 0,
        "reaper": 0,
    }


class _Gauge:
    def __init__(self) -> None:
        self.values: dict[tuple[str, str], int] = {}

    def set(self, value: int, attributes: dict[str, str]) -> None:
        self.values[(attributes[names.ATTR_CHANNEL], "")] = value


@pytest.mark.postgres
async def test_pages_without_a_deliverer_are_reported_loudly(
    pg_url: str, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The example policy pages on-call contacts with ``pager: true``. With no paging
    provider configured, the worker says so at error level, and a page row waiting for a
    deliverer shows up in ``relay.outbox.undeliverable``."""
    recorder = _Gauge()
    monkeypatch.setattr(worker_module, "gauge", lambda name: recorder)
    settings = Settings.model_validate({"database": {"url": pg_url}})
    from relay.app.wiring import build_runtime

    rt = await build_runtime(settings, role="worker", overrides=Overrides())
    try:
        seeded = await seed_portfolio(rt.db)
        async with rt.db.transaction() as conn:
            await enqueue(
                conn,
                NewOutboxMessage(
                    portfolio_id=seeded.portfolio_id,
                    idempotency_key="test/page/1",
                    channel=OutboxChannel.PAGE,
                    recipient="on-call-primary",
                    payload=PagePayload(
                        dedup_key="incident-1",
                        severity=Severity.EMERGENCY,
                        summary="gas",
                        contact="on-call-primary",
                    ),
                    urgent=True,
                ),
            )
        loop = coverage_loop(rt, {OutboxChannel.PAGE}, interval_s=3600)
        stop = asyncio.Event()
        caplog.set_level(logging.ERROR, logger="relay.app.worker")
        task = asyncio.ensure_future(loop.run(stop))
        async with asyncio.timeout(5):
            while ("page", "") not in recorder.values:  # noqa: ASYNC110 - another task's state
                await asyncio.sleep(0.01)
        stop.set()
        await asyncio.wait_for(task, 5)
    finally:
        await rt.aclose()
    assert recorder.values[("page", "")] == 1
    messages = [(r.getMessage(), getattr(r, "outcome", "")) for r in caplog.records]
    gaps = [o for m, o in messages if m == "emergency route without a deliverer"]
    assert gaps
    assert all("is routed to page" in o for o in gaps)
    assert any(m == "outbound messages waiting on a channel with no deliverer" for m, _ in messages)


@pytest.mark.postgres
async def test_reaper_loop_closes_abandoned_calls(pg_url: str) -> None:
    db = await Database.connect(pg_url)
    try:
        seeded = await seed_portfolio(db)
        async with db.acquire() as conn:
            await conn.execute(
                "INSERT INTO call_sessions (id, portfolio_id, carrier, carrier_call_id, "
                "started_at) VALUES (gen_random_uuid(), $1, 'twilio', 'CA-old', $2)",
                seeded.portfolio_id,
                datetime.now(UTC) - timedelta(hours=3),
            )
        settings = Settings.model_validate({"database": {"url": pg_url}})
        stop = asyncio.Event()
        task = asyncio.create_task(run_worker(settings, stop, backoff=FAST))
        async with asyncio.timeout(10):
            while True:
                async with db.acquire() as conn:
                    ended = await conn.fetchval(
                        "SELECT ended_at FROM call_sessions WHERE carrier_call_id = 'CA-old'"
                    )
                if ended is not None:
                    break
                await asyncio.sleep(0.05)
        stop.set()
        await asyncio.wait_for(task, 10)
    finally:
        await db.close()


def test_json_logs_keep_identifiers_and_drop_bodies() -> None:
    record = logging.LogRecord("relay.x", logging.INFO, __file__, 1, "sms routed", None, None)
    record.conversation_id = "c-1"
    record.call_sid = "CA1"
    record.body = "my door code is 1234"
    record.from_number = "+15555550100"
    try:
        # Built at run time so the source line in the traceback does not contain it.
        raise ValueError("-".join(["provider", "payload", "echo"]))
    except ValueError:
        import sys

        record.exc_info = sys.exc_info()
    line = json.loads(JsonFormatter().format(record))
    assert line["msg"] == "sms routed"
    assert line["conversation_id"] == "c-1"
    assert line["call_sid"] == "CA1"
    assert "body" not in line
    assert "from_number" not in line
    assert "1234" not in json.dumps(line)
    assert line["exc_type"] == "ValueError"
    assert "test_json_logs_keep_identifiers_and_drop_bodies" in line["traceback"]
    assert "provider-payload-echo" not in json.dumps(line)
