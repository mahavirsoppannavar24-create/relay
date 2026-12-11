"""Application surface: health and readiness, draining, explicit capability-unavailable
responses, console configuration, security headers and the OpenAPI document."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from relay.app.api import (
    DEFAULT_MAX_BODY_BYTES,
    SENDGRID_INBOUND_MAX_BODY_BYTES,
    CallHandlerProxy,
    DrainingServer,
    create_app,
)
from relay.app.wiring import Overrides
from relay.config.settings import Settings
from relay.domain.enums import OutboxChannel, Severity
from relay.integrations.delivery.protocol import NewOutboxMessage, PagePayload
from relay.realtime.contracts import IncomingCall
from relay.storage.db import Database
from relay.storage.outbox import enqueue
from tests.app.conftest import Api, RecordingGateway, api_settings
from tests.app.oidc import AUDIENCE, ISSUER, TestIssuer
from tests.app.server import running_server
from tests.conversations.support import seed_portfolio, seed_request
from tests.testkit.temporal import time_skipping_env

pytestmark = pytest.mark.postgres


@asynccontextmanager
async def started(
    settings: Settings, overrides: Overrides | None = None
) -> AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]:
    app = create_app(settings, overrides=overrides, oidc_http=TestIssuer().http())
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client,
    ):
        yield app, client


class FakeHost:
    """Stands in for the voice call host where only ``active_calls`` matters."""

    def __init__(self, active: int) -> None:
        self.active_calls = active


async def test_health_and_readiness_without_temporal(api: Api) -> None:
    r = await api.client.get("/healthz")
    assert (r.status_code, r.json()) == (200, {"status": "ok"})
    r = await api.client.get("/readyz")
    assert r.status_code == 200
    # The seeded policy routes on-call contacts to a pager and SMS, and no provider for
    # either is configured: reported as degraded, without leaving rotation.
    assert r.json() == {
        "ready": True,
        "checks": {
            "database": "ok",
            "temporal": "not configured",
            "delivery": "degraded: on-call routes without a deliverer (page, sms)",
        },
    }


async def test_pages_nobody_can_deliver_are_visible_to_operators(api: Api) -> None:
    caps = (await api.client.get("/v1/capabilities", headers=api.auth())).json()
    assert caps["paging"]["available"] is False
    assert "on-call contact 'on-call-primary' is routed to page" in caps["paging"]["detail"]
    async with api.db.transaction() as conn:
        await enqueue(
            conn,
            NewOutboxMessage(
                portfolio_id=api.seeded.portfolio_id,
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
    rows = (await api.client.get("/v1/delivery/undeliverable", headers=api.auth())).json()
    assert [(r["portfolio"], r["channel"], r["pending"]) for r in rows] == [
        ("example-portfolio", "page", 1)
    ]
    assert any("PAGERDUTY" in m for m in rows[0]["missing"])
    # Portfolio scoping applies to both.
    scoped = api.auth(portfolios=["other-portfolio"])
    assert (await api.client.get("/v1/delivery/undeliverable", headers=scoped)).json() == []
    caps = (await api.client.get("/v1/capabilities", headers=scoped)).json()
    assert "detail" not in caps["paging"]


async def test_readiness_delivery_ok_when_every_on_call_route_is_configured(pg_url: str) -> None:
    settings = api_settings(
        pg_url,
        paging={"pagerduty_routing_key": "test-routing-key"},
        twilio={
            "account_sid": "ACtest",
            "auth_token": "test-token",
            "from_number": "+15555550199",
        },
        http={"public_base_url": "https://relay.example.test"},
    )
    db = await Database.connect(pg_url)
    try:
        await seed_portfolio(db)
    finally:
        await db.close()
    async with started(settings) as (_app, client):
        r = await client.get("/readyz")
    assert r.json()["checks"]["delivery"] == "ok"


async def test_readiness_fails_when_temporal_unreachable(pg_url: str) -> None:
    # Port 9 (discard) on loopback: nothing listens there.
    settings = api_settings(pg_url, temporal={"address": "127.0.0.1:9"})
    async with started(settings) as (_app, client):
        r = await client.get("/readyz")
    assert r.status_code == 503
    body = r.json()
    assert body["ready"] is False
    assert body["checks"]["database"] == "ok"
    assert body["checks"]["temporal"].startswith("unreachable")


@pytest.mark.temporal
async def test_readiness_with_temporal(pg_url: str) -> None:
    async with time_skipping_env() as env:
        settings = api_settings(pg_url, temporal={"address": "127.0.0.1:1"})
        async with started(settings, Overrides(temporal_client=env.client)) as (_app, client):
            r = await client.get("/readyz")
    assert r.json()["checks"]["temporal"] == "ok", r.text
    assert r.status_code == 200


async def test_drain_stops_admission_and_readiness(api: Api) -> None:
    state = api.state
    proxy = CallHandlerProxy(state)
    call = IncomingCall(
        carrier="twilio", call_id="CA1", from_number="+15555550100", to_number="+15555550198"
    )
    admission = await proxy.admit(call)
    # Voice is not configured in this app: the host itself refuses.
    assert admission.accepted is False

    host = FakeHost(active=1)
    state.call_host = host  # type: ignore[assignment]

    async def hang_up_later() -> None:
        await asyncio.sleep(0.3)
        host.active_calls = 0

    task = asyncio.create_task(hang_up_later())
    began = time.monotonic()
    assert await state.drain(5) == 0
    assert time.monotonic() - began >= 0.25
    await task
    assert state.draining is True
    refused = await proxy.admit(call)
    assert refused.accepted is False
    assert refused.reject_message
    r = await api.client.get("/readyz")
    assert r.status_code == 503
    assert r.json()["checks"]["admission"] == "draining"

    host.active_calls = 2
    assert await state.drain(0.2) == 2  # gives up at the deadline
    host.active_calls = 0  # let the fixture's shutdown drain finish at once


async def test_draining_server_drains_before_closing_connections(pg_url: str) -> None:
    issuer = TestIssuer()
    app = create_app(
        api_settings(pg_url),
        overrides=Overrides(gateway=RecordingGateway()),
        oidc_http=issuer.http(),
    )
    state = app.state.relay
    host = FakeHost(active=1)
    order: list[str] = []
    db = await Database.connect(pg_url)
    await seed_portfolio(db)
    try:
        async with running_server(app, server_cls=DrainingServer, state=state) as (address, srv):
            state.call_host = host
            async with (
                httpx.AsyncClient(base_url=f"http://{address}", timeout=20) as client,
                client.stream("GET", "/v1/stream", headers=issuer.bearer()) as stream,
            ):
                lines = stream.aiter_lines()

                async def finish_call() -> None:
                    async with asyncio.timeout(10):
                        while not state.draining:  # noqa: ASYNC110 - polls state owned by another task
                            await asyncio.sleep(0.01)
                    order.append("draining")
                    await asyncio.sleep(0.3)
                    order.append("call ended")
                    host.active_calls = 0

                finisher = asyncio.create_task(finish_call())
                srv.should_exit = True
                events = []
                async with asyncio.timeout(10):
                    async for line in lines:
                        if line.startswith("event: "):
                            events.append(line[7:])
                order.append("stream closed")
                await finisher
        assert events[0] == "ready"
        assert events[-1] == "shutdown"
        assert order == ["draining", "call ended", "stream closed"]
    finally:
        await db.close()


async def test_operator_auth_unconfigured_is_explicit_503(pg_url: str) -> None:
    settings = Settings.model_validate({"database": {"url": pg_url}})
    async with started(settings) as (_app, client):
        r = await client.get("/v1/requests", headers={"Authorization": "Bearer x"})
        assert r.status_code == 503
        body = r.json()
        assert body["code"] == "capability_unavailable"
        assert body["details"]["capability"] == "operator_auth"
        assert "RELAY_OIDC__ISSUER" in body["message"]
        assert r.headers["retry-after"]
        config = (await client.get("/console/config.json")).json()
        assert config == {
            "issuer": None,
            "client_id": None,
            "audience": None,
            "roles_claim": "roles",
        }


async def test_workflows_unconfigured_commands_are_503(pg_url: str) -> None:
    issuer = TestIssuer()
    app = create_app(api_settings(pg_url), oidc_http=issuer.http())
    db = await Database.connect(pg_url)
    try:
        seeded = await seed_portfolio(db)
        rid = await seed_request(db, seeded.portfolio_id, unit_ref="pms:unit:1")
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c,
        ):
            r = await c.post(
                f"/v1/requests/{rid}/cancel",
                json={"reason": "x"},
                headers={**issuer.bearer(["operator"]), "Idempotency-Key": "k"},
            )
            assert r.status_code == 503
            assert r.json()["details"]["capability"] == "workflows"
            detail = (await c.get(f"/v1/requests/{rid}", headers=issuer.bearer())).json()
            assert detail["source"] == "projection"
            assert detail["live_unavailable_reason"] == "capability_unavailable"
            caps = (await c.get("/v1/capabilities", headers=issuer.bearer())).json()
            assert caps["workflows"] == {"available": False, "missing": ["RELAY_TEMPORAL__ADDRESS"]}
    finally:
        await db.close()


async def test_console_config_and_security_headers(api: Api) -> None:
    r = await api.client.get("/console/config.json")
    assert r.json() == {
        "issuer": ISSUER,
        "client_id": None,
        "audience": AUDIENCE,
        "roles_claim": "roles",
    }
    page = await api.client.get("/console/")
    if page.status_code == 200:
        csp = page.headers["content-security-policy"]
        assert "frame-ancestors 'self'" in csp
        assert "frame-src 'self' https://issuer.example.test;" in csp
        assert "connect-src 'self' https://issuer.example.test;" in csp
        assert page.headers["x-frame-options"] == "SAMEORIGIN"
    r = await api.client.get("/v1/capabilities", headers=api.auth())
    assert r.headers["x-content-type-options"] == "nosniff"
    assert r.headers["cache-control"] == "no-store"


def test_openapi_documents_every_operator_endpoint() -> None:
    doc: dict[str, Any] = create_app(Settings()).openapi()
    paths = doc["paths"]
    expected = {
        ("get", "/v1/capabilities"),
        ("get", "/v1/portfolios"),
        ("get", "/v1/requests"),
        ("get", "/v1/requests/{request_id}"),
        ("get", "/v1/requests/{request_id}/timeline"),
        ("get", "/v1/requests/{request_id}/decisions"),
        ("post", "/v1/requests/{request_id}/approval"),
        ("post", "/v1/requests/{request_id}/emergency-ack"),
        ("post", "/v1/requests/{request_id}/cancel"),
        ("post", "/v1/requests/{request_id}/reschedule"),
        ("post", "/v1/requests/{request_id}/assign-vendor"),
        ("get", "/v1/conversations/{conversation_id}/events"),
        ("get", "/v1/calls/active"),
        ("get", "/v1/handoffs"),
        ("get", "/v1/delivery/undeliverable"),
        ("get", "/v1/portfolios/{slug}/policies"),
        ("post", "/v1/portfolios/{slug}/policies"),
        ("post", "/v1/portfolios/{slug}/policies/{version}/activate"),
        ("get", "/v1/stream"),
        ("get", "/healthz"),
        ("get", "/readyz"),
    }
    documented = {(m, p) for p, ops in paths.items() for m in ops}
    assert expected <= documented
    # Carrier webhooks are not part of the operator contract.
    assert not any(p.startswith(("/voice", "/webhooks")) for p in paths)
    for method, path in expected:
        op = paths[path][method]
        if path.startswith("/v1/"):
            assert op["security"] == [{"HTTPBearer": []}], path
        if method == "post":
            params = {p["name"] for p in op.get("parameters", [])}
            assert "Idempotency-Key" in params, path
            assert "409" in op["responses"], path
    policy_body = paths["/v1/portfolios/{slug}/policies"]["post"]["requestBody"]
    assert "application/yaml" in policy_body["content"]
    assert doc["info"]["title"] == "Relay operator API"


# --- request body limits ----------------------------------------------------------------------

WEBHOOK_SETTINGS: dict[str, Any] = {
    "http": {"public_base_url": "https://relay.example.test"},
    "twilio": {"account_sid": "ACtest", "auth_token": "test-auth-token"},
    # Any syntactically valid key: an oversized body must be refused before it is checked.
    "telnyx": {"public_key": "dGVzdC10ZWxueXgtcHVibGljLWtleS0zMi1ieXRlcyE="},
    "sendgrid": {"inbound_token": "test-inbound-token-0123456789abcdef"},
}


class Streamed:
    """A chunked request body (no Content-Length) that records how much the server pulled,
    so a test can tell a refusal after a bounded read from one after buffering it all."""

    def __init__(self, total: int, chunk: int = 4096, byte: bytes = b"a") -> None:
        self.total = total
        self.chunk = chunk
        self.byte = byte
        self.sent = 0

    async def __aiter__(self) -> AsyncIterator[bytes]:
        while self.sent < self.total:
            self.sent += self.chunk
            yield self.byte * self.chunk


@pytest.mark.parametrize(
    ("path", "content_type"),
    [
        ("/webhooks/twilio/sms", "application/x-www-form-urlencoded"),
        ("/webhooks/twilio/sms-status", "application/x-www-form-urlencoded"),
        ("/voice/twilio/inbound", "application/x-www-form-urlencoded"),
        ("/voice/twilio/status", "application/x-www-form-urlencoded"),
        ("/voice/telnyx/webhook", "application/json"),
        ("/v1/requests/0190a0a0-0000-7000-8000-000000000001/cancel", "application/json"),
    ],
)
async def test_oversized_unauthenticated_bodies_are_refused_before_buffering(
    pg_url: str, path: str, content_type: str
) -> None:
    # No signature and no bearer token: the body would be rejected anyway, but only after it
    # had been read. The limit must stop the read itself.
    settings = api_settings(pg_url, **WEBHOOK_SETTINGS)
    async with started(settings) as (_app, client):
        declared = await client.post(
            path, content=b"Body=" + b"a" * (2 * 1024 * 1024),
            headers={"Content-Type": content_type},
        )  # fmt: skip
        assert declared.status_code == 413, declared.text
        assert declared.json()["code"] == "payload_too_large"

        body = Streamed(total=64 * 1024 * 1024)
        chunked = await client.post(path, content=body, headers={"Content-Type": content_type})
        assert chunked.status_code == 413, chunked.text
        assert chunked.json()["code"] == "payload_too_large"
        # Refused at the limit, not after the 64 MiB the client was willing to send.
        assert body.sent <= DEFAULT_MAX_BODY_BYTES + 2 * body.chunk


async def test_bodies_within_the_limit_still_reach_signature_checks(pg_url: str) -> None:
    settings = api_settings(pg_url, **WEBHOOK_SETTINGS)
    async with started(settings) as (_app, client):
        r = await client.post(
            "/webhooks/twilio/sms",
            data={"From": "+15555550100", "Body": "x" * (DEFAULT_MAX_BODY_BYTES // 2)},
        )
        assert r.status_code == 403  # unsigned: refused by the signature check, not the size


async def test_sendgrid_inbound_has_a_larger_limit_behind_its_path_token(pg_url: str) -> None:
    settings = api_settings(pg_url, **WEBHOOK_SETTINGS)
    attachment = {"attachment1": ("photo.jpg", b"\xff" * (1024 * 1024), "image/jpeg")}
    async with started(settings) as (_app, client):
        # An e-mail with a 1 MiB attachment is far above the default limit and accepted.
        r = await client.post(
            "/webhooks/sendgrid/inbound/test-inbound-token-0123456789abcdef",
            data={"attachments": "1"},
            files=attachment,
        )
        assert r.status_code == 200, r.text
        # A wrong path token is refused without reading the body at all.
        body = Streamed(total=8 * 1024 * 1024)
        r = await client.post(
            "/webhooks/sendgrid/inbound/wrong-token",
            content=body,
            headers={"Content-Type": "multipart/form-data; boundary=x"},
        )
        assert r.status_code == 403
        assert body.sent == 0
        # Above the SendGrid limit the size check refuses before the parser sees it.
        r = await client.post(
            "/webhooks/sendgrid/inbound/test-inbound-token-0123456789abcdef",
            content=b"",
            headers={
                "Content-Type": "multipart/form-data; boundary=x",
                "Content-Length": str(SENDGRID_INBOUND_MAX_BODY_BYTES + 1),
            },
        )
        assert r.status_code == 413


async def test_portfolio_scope_requirement_is_configurable_and_reported(pg_url: str) -> None:
    strict = api_settings(pg_url)
    relaxed = api_settings(
        pg_url,
        oidc={"issuer": ISSUER, "audience": AUDIENCE, "require_portfolio_scope": False},
    )
    for settings, expected in ((strict, "portfolio scope required"), (relaxed, "not required")):
        async with started(settings) as (app, _client):
            verifier = app.state.relay.verifier
            assert verifier is not None
            assert expected in verifier.describe_scope()
