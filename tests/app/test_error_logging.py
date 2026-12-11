"""Error logs name the matched route template, never the concrete path (which can carry the
Inbound Parse secret token)."""

from __future__ import annotations

import logging

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from relay.app.errors import install_error_handlers
from relay.domain.errors import ProviderError

SECRET = "s3cret-path-token-0123456789abcdefgh"


async def test_unhandled_and_5xx_errors_log_the_route_template(
    caplog: pytest.LogCaptureFixture,
) -> None:
    app = FastAPI()
    install_error_handlers(app)

    @app.post("/webhooks/sendgrid/inbound/{token}")
    async def inbound(token: str) -> None:
        raise ProviderError("db", "unavailable", retryable=True)

    @app.post("/boom/{token}")
    async def boom(token: str) -> None:
        raise RuntimeError("unexpected")

    transport = ASGITransport(app=app, raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        with caplog.at_level(logging.WARNING, logger="relay.app.errors"):
            r1 = await client.post(f"/webhooks/sendgrid/inbound/{SECRET}")
            r2 = await client.post(f"/boom/{SECRET}")
    assert r1.status_code >= 500
    assert r2.status_code == 500
    paths = [getattr(rec, "path", None) for rec in caplog.records]
    assert "/webhooks/sendgrid/inbound/{token}" in paths
    assert "/boom/{token}" in paths
    assert all(SECRET not in str(p) for p in paths)
    assert all(SECRET not in rec.getMessage() for rec in caplog.records)
