"""The console against the real API application: served at /console, and every endpoint it
calls is one the application documents. No database is needed; the lifespan is not run."""

from __future__ import annotations

import re
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest

from relay.app.api import create_app
from relay.config.settings import Settings
from relay.console import STATIC_DIR

ISSUER = "https://issuer.example.test/realms/relay"
COMMANDS = ("approval", "emergency-ack", "cancel", "reschedule", "assign-vendor")


@pytest.fixture
def app_settings() -> Settings:
    return Settings(
        oidc={"issuer": ISSUER, "audience": "relay-api", "console_client_id": "relay-console"}
    )


@pytest.fixture
async def client(app_settings: Settings) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(app_settings)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as c:
        yield c


async def test_every_console_file_is_served_under_console(client: httpx.AsyncClient) -> None:
    index = await client.get("/console/")
    assert index.status_code == 200
    assert "text/html" in index.headers["content-type"]
    assert index.text == (STATIC_DIR / "index.html").read_text(encoding="utf-8")
    for name in ("app.js", "lib.js", "styles.css"):
        r = await client.get(f"/console/{name}")
        assert r.status_code == 200, name
        assert r.content == (STATIC_DIR / name).read_bytes()
    assert "javascript" in (await client.get("/console/app.js")).headers["content-type"]


async def test_console_config_has_the_values_the_console_reads(client: httpx.AsyncClient) -> None:
    config = (await client.get("/console/config.json")).json()
    assert config == {
        "issuer": ISSUER,
        "client_id": "relay-console",
        "audience": "relay-api",
        "roles_claim": "roles",
    }


async def test_csp_lets_the_console_reach_only_its_issuer(client: httpx.AsyncClient) -> None:
    csp = (await client.get("/console/")).headers["content-security-policy"]
    directives = {d.split()[0]: d.split()[1:] for d in csp.split(";") if d.strip()}
    assert directives["script-src"] == ["'self'"]
    assert directives["connect-src"] == ["'self'", "https://issuer.example.test"]


def _documented(app_settings: Settings) -> set[tuple[str, str]]:
    doc: dict[str, Any] = create_app(app_settings).openapi()
    return {
        (method, re.sub(r"\{[^}]+\}", "{}", path))
        for path, ops in doc["paths"].items()
        for method in ops
    }


def _console_calls() -> list[tuple[str, str]]:
    """(method, path template) for each API path the console source builds."""
    source = (STATIC_DIR / "app.js").read_text(encoding="utf-8")
    calls: list[tuple[str, str]] = []
    for raw in re.findall(r"[`'\"](/v1/[^`'\"]*)[`'\"]", source):
        path = re.sub(r"\$\{[^}]*\}", "{}", raw)
        if path == "/v1/stream":
            continue  # streamed through fetch; documented in the module docstring of sse.py
        if path == "/v1/requests/{}/{}":
            calls.extend(("post", f"/v1/requests/{{}}/{c}") for c in COMMANDS)
        elif path.endswith(("/policies", "/activate")) and "/portfolios/" in path:
            calls.append(("post", path))
            if path.endswith("/policies"):
                calls.append(("get", path))
        else:
            calls.append(("get", path))
    return calls


def test_console_only_calls_documented_endpoints(app_settings: Settings) -> None:
    documented = _documented(app_settings)
    calls = _console_calls()
    assert len(calls) >= 12, calls
    missing = [call for call in calls if call not in documented]
    assert not missing, f"console calls endpoints the API does not document: {missing}"
