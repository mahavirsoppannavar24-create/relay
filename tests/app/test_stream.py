"""Change stream: hub semantics (bounded queues, resync on overflow, portfolio filter) and
end-to-end delivery of ``notify_change`` through LISTEN to an SSE client over real HTTP."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from relay.app.api import create_app
from relay.app.sse import ChangeHub, StreamEvent, event_stream, format_event
from relay.app.wiring import Overrides
from relay.domain.errors import NotFound
from relay.storage.db import Database
from relay.storage.notify import Change, ChangeKind, notify_change
from tests.app.conftest import RecordingGateway, api_settings
from tests.app.oidc import TestIssuer
from tests.app.server import running_server
from tests.conversations.support import seed_portfolio


def _change(pid: uuid.UUID, entity: str = "r1") -> Change:
    return Change(ChangeKind.REQUEST, pid, entity, {"action": "test"})


# --- hub ----------------------------------------------------------------------------------------


def test_overflow_replaces_backlog_with_single_resync() -> None:
    hub = ChangeHub(queue_size=3)
    slow = hub.subscribe(None)
    fast = hub.subscribe(None)
    assert slow is not None
    assert fast is not None
    pid = uuid.uuid4()
    for i in range(3):
        hub.publish(_change(pid, f"r{i}"), "north")
        fast.queue.get_nowait()
    hub.publish(_change(pid, "r3"), "north")  # slow's queue is full now -> resync
    events = [slow.queue.get_nowait() for _ in range(slow.queue.qsize())]
    assert [e.event for e in events] == ["resync"]
    assert events[0].data == {"reason": "overflow"}
    assert slow.overflows == 1
    # The fast subscriber was unaffected.
    assert fast.queue.get_nowait().data["id"] == "r3"
    # After the resync the slow subscriber receives normally again.
    hub.publish(_change(pid, "r4"), "north")
    assert slow.queue.get_nowait().data["id"] == "r4"


def test_portfolio_filter_limit_and_close() -> None:
    hub = ChangeHub(max_subscribers=2)
    north = hub.subscribe(frozenset({"north"}))
    everyone = hub.subscribe(None)
    assert north is not None
    assert everyone is not None
    assert hub.subscribe(None) is None  # at capacity
    pid = uuid.uuid4()
    hub.publish(_change(pid), "south")
    assert north.queue.empty()
    assert everyone.queue.get_nowait().data["portfolio"] == "south"
    hub.publish(_change(pid), "north")
    assert north.queue.get_nowait().data["portfolio"] == "north"
    hub.publish(_change(pid), "north")
    hub.close_all("shutdown")
    assert [north.queue.get_nowait().event] == ["shutdown"]
    hub.publish(_change(pid), "north")
    assert north.queue.empty()
    hub.unsubscribe(north)
    assert hub.subscribers == 1


async def test_event_stream_heartbeats_and_expiry() -> None:
    hub = ChangeHub()
    sub = hub.subscribe(None)
    assert sub is not None
    expires = datetime.now(UTC) + timedelta(seconds=0.35)
    chunks = [c async for c in event_stream(sub, expires_at=expires, heartbeat_s=0.1)]
    assert chunks[0] == "retry: 3000\n\n"
    names = [c.split("event: ")[1].split("\n")[0] for c in chunks[1:]]
    assert names[0] == "ready"
    assert names[-1] == "expired"
    assert names.count("heartbeat") >= 2
    assert format_event(StreamEvent("x", {"a": "é"}), 7) == 'id: 7\nevent: x\ndata: {"a":"é"}\n\n'


# --- over HTTP --------------------------------------------------------------------------------


async def _events(response: httpx.Response) -> AsyncIterator[tuple[str, dict[str, Any]]]:
    name = ""
    async for line in response.aiter_lines():
        if line.startswith("event: "):
            name = line[7:]
        elif line.startswith("data: "):
            yield name, json.loads(line[6:])


async def _next_event(
    events: AsyncIterator[tuple[str, dict[str, Any]]], *, skip: tuple[str, ...] = ("heartbeat",)
) -> tuple[str, dict[str, Any]]:
    async with asyncio.timeout(10):
        async for name, data in events:
            if name not in skip:
                return name, data
    raise AssertionError("stream ended")


@pytest.mark.postgres
async def test_notifications_reach_subscribers_filtered_and_resync_after_listener_loss(
    pg_url: str,
) -> None:
    issuer = TestIssuer()
    app = create_app(
        api_settings(pg_url),
        overrides=Overrides(gateway=RecordingGateway()),
        oidc_http=issuer.http(),
    )
    db = await Database.connect(pg_url)
    try:
        seeded = await seed_portfolio(db)
        other = uuid.uuid4()
        async with db.acquire() as conn:
            await conn.execute(
                "INSERT INTO portfolios (id, slug, display_name) "
                "VALUES ($1, 'other-portfolio', 'O')",
                other,
            )
        async with (
            running_server(app) as (address, _server),
            httpx.AsyncClient(base_url=f"http://{address}", timeout=20) as client,
        ):
            listener = app.state.listener
            async with asyncio.timeout(10):
                await listener.listening.wait()

            r = await client.get("/v1/stream")
            assert r.status_code == 401

            all_headers = issuer.bearer(["viewer"])
            scoped_headers = issuer.bearer(["viewer"], portfolios=["other-portfolio"])
            async with (
                client.stream("GET", "/v1/stream", headers=all_headers) as everything,
                client.stream("GET", "/v1/stream", headers=scoped_headers) as scoped,
            ):
                assert everything.status_code == 200
                assert everything.headers["content-type"].startswith("text/event-stream")
                assert everything.headers["cache-control"] == "no-store"
                all_events = _events(everything)
                scoped_events = _events(scoped)
                assert (await _next_event(all_events))[0] == "ready"
                assert (await _next_event(scoped_events))[0] == "ready"

                async with db.transaction() as conn:
                    await notify_change(conn, _change(seeded.portfolio_id, "in-example"))
                    await notify_change(
                        conn, Change(ChangeKind.CONVERSATION, other, "in-other", {"seq": 4})
                    )
                name, data = await _next_event(all_events)
                assert (name, data["id"], data["portfolio"]) == (
                    "request",
                    "in-example",
                    "example-portfolio",
                )
                name, data = await _next_event(all_events)
                assert (name, data["id"], data["detail"]) == (
                    "conversation",
                    "in-other",
                    {"seq": 4},
                )
                # The scoped subscriber only sees its portfolio.
                name, data = await _next_event(scoped_events)
                assert (name, data["id"]) == ("conversation", "in-other")

                # A rolled-back transaction notifies nobody (the next event the scoped
                # subscriber sees below is the resync, not this change).
                async def rolled_back() -> None:
                    async with db.transaction() as conn:
                        await notify_change(conn, _change(other, "rolled-back"))
                        raise RuntimeError("abort")

                with pytest.raises(RuntimeError):
                    await rolled_back()

                # Losing the LISTEN connection: on reconnect everyone is told to resync.
                pid = listener.backend_pid
                async with db.acquire() as conn:
                    await conn.execute("SELECT pg_terminate_backend($1)", pid)
                name, data = await _next_event(scoped_events)
                assert (name, data) == ("resync", {"reason": "listener_reconnected"})
                assert listener.backend_pid != pid
                async with db.transaction() as conn:
                    await notify_change(conn, _change(other, "after-reconnect"))
                name, data = await _next_event(scoped_events)
                assert data["id"] == "after-reconnect"
                assert app.state.relay.hub.subscribers == 2
        # Shutdown closed every stream and the hub is empty.
        assert app.state.relay.hub.subscribers == 0
    finally:
        await db.close()


@pytest.mark.postgres
async def test_policy_change_notification_invalidates_cached_policy(pg_url: str) -> None:
    issuer = TestIssuer()
    app = create_app(
        api_settings(pg_url),
        overrides=Overrides(gateway=RecordingGateway()),
        oidc_http=issuer.http(),
    )
    db = await Database.connect(pg_url)
    try:
        seeded = await seed_portfolio(db)
        async with app.router.lifespan_context(app):
            state = app.state.relay
            async with asyncio.timeout(10):
                await app.state.listener.listening.wait()
            policies = state.rt().policies
            first = await policies.get_active(seeded.portfolio_id)
            async with db.transaction() as conn:
                await conn.execute(
                    "UPDATE policy_versions SET is_active = false WHERE portfolio_id = $1",
                    seeded.portfolio_id,
                )
                await notify_change(
                    conn, Change(ChangeKind.POLICY, seeded.portfolio_id, "example-portfolio")
                )
            async with asyncio.timeout(10):
                while True:
                    try:
                        await policies.get_active(seeded.portfolio_id)
                    except NotFound:  # re-read after invalidation: no active policy any more
                        break
                    await asyncio.sleep(0.05)
            assert first is not None
    finally:
        await db.close()
