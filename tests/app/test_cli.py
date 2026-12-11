"""``relay`` CLI against PostgreSQL. Commands run in a worker thread (each one owns its
event loop via ``asyncio.run``)."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from relay.cli import main
from relay.storage.db import Database

pytestmark = pytest.mark.postgres

EXAMPLE_POLICY = Path(__file__).parents[2] / "examples" / "policy" / "portfolio.example.yaml"
SLUG = "example-portfolio"


@pytest.fixture
def env(pg_url: str, monkeypatch: pytest.MonkeyPatch) -> str:
    for name in list(__import__("os").environ):
        if name.startswith("RELAY_"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("RELAY_DATABASE__URL", pg_url)
    return pg_url


async def relay(*argv: str) -> int:
    return await asyncio.to_thread(main, list(argv))


async def test_migrate_is_idempotent(env: str, capsys: pytest.CaptureFixture[str]) -> None:
    assert await relay("migrate") == 0
    assert capsys.readouterr().out.strip() == "database schema is up to date"


async def test_portfolio_policy_and_endpoint_administration(
    env: str, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    assert await relay("portfolio", "create", SLUG, "--name", "Example", "--by", "ops") == 0
    assert "created" in capsys.readouterr().out
    assert await relay("portfolio", "create", SLUG, "--name", "Example") == 0
    assert "already exists" in capsys.readouterr().out

    assert await relay("policy", "publish", "--portfolio", SLUG, str(EXAMPLE_POLICY)) == 0
    out = capsys.readouterr().out
    assert "version 1 published" in out
    assert "(active)" not in out
    assert await relay("policy", "publish", "--portfolio", SLUG, str(EXAMPLE_POLICY)) == 0
    assert "already published" in capsys.readouterr().out
    assert await relay("policy", "activate", "--portfolio", SLUG, "1") == 0
    assert "version 1 is active" in capsys.readouterr().out
    revised = tmp_path / "v2.yaml"
    revised.write_text(
        EXAMPLE_POLICY.read_text().replace("max_amount_cents: 250000", "max_amount_cents: 1000"),
        encoding="utf-8",
    )
    assert await relay("policy", "publish", "--portfolio", SLUG, str(revised), "--activate") == 0
    assert "version 2 published (active)" in capsys.readouterr().out
    assert await relay("policy", "list", "--portfolio", SLUG) == 0
    listing = capsys.readouterr().out.splitlines()
    assert listing[0].startswith("  v1")
    assert listing[1].startswith("* v2")

    assert await relay("policy", "activate", "--portfolio", SLUG, "7") == 1
    assert "error:" in capsys.readouterr().err
    assert await relay("policy", "list", "--portfolio", "missing") == 1
    assert "does not exist" in capsys.readouterr().err

    args = ("endpoint", "add", "--portfolio", SLUG, "--channel", "sms", "--provider", "twilio")
    assert await relay(*args, "--address", "+1 (555) 555-0199") == 0
    assert "sms +15555550199 -> example-portfolio (twilio)" in capsys.readouterr().out
    assert await relay(*args, "--address", "+15555550199") == 0
    assert "already present" in capsys.readouterr().out
    assert await relay("portfolio", "create", "second", "--name", "Second") == 0
    capsys.readouterr()
    clash = ("endpoint", "add", "--portfolio", "second", "--channel", "sms", "--provider", "twilio")
    assert await relay(*clash, "--address", "+15555550199") == 1
    assert "already routes to example-portfolio" in capsys.readouterr().err
    assert await relay(*clash, "--address", "not a number") == 1
    capsys.readouterr()
    email = ("endpoint", "add", "--portfolio", SLUG, "--channel", "email", "--provider", "sendgrid")
    assert await relay(*email, "--address", "Maintenance <Maint@Example.com>") == 0
    capsys.readouterr()
    assert await relay("endpoint", "list") == 0
    rows = [line.split("\t") for line in capsys.readouterr().out.splitlines()]
    assert rows == [
        [SLUG, "email", "maint@example.com", "sendgrid"],
        [SLUG, "sms", "+15555550199", "twilio"],
    ]

    db = await Database.connect(env)
    try:
        async with db.acquire() as conn:
            audit = await conn.fetch(
                "SELECT actor_id, action, target_id FROM audit_log ORDER BY id"
            )
    finally:
        await db.close()
    actions = [(r["action"], r["target_id"]) for r in audit]
    assert actions == [
        ("portfolio_create", SLUG),
        ("policy_publish", SLUG),
        ("policy_publish", SLUG),
        ("policy_activate", f"{SLUG}/v1"),
        ("policy_publish", SLUG),
        ("endpoint_add", "sms:+15555550199"),
        ("portfolio_create", "second"),
        ("endpoint_add", "email:maint@example.com"),
    ]
    assert audit[0]["actor_id"] == "ops"
    assert all(r["actor_id"].startswith("cli:") for r in audit[1:])


async def test_policy_publish_rejects_invalid_and_mismatched(
    env: str, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    assert await relay("portfolio", "create", "other", "--name", "Other") == 0
    capsys.readouterr()
    # The example policy names a different portfolio.
    assert await relay("policy", "publish", "--portfolio", "other", str(EXAMPLE_POLICY)) == 1
    assert "error:" in capsys.readouterr().err
    bad = tmp_path / "bad.yaml"
    bad.write_text("apiVersion: nope\n", encoding="utf-8")
    assert await relay("policy", "validate", str(bad)) == 1
    assert await relay("policy", "publish", "--portfolio", "other", str(bad)) == 1
    assert await relay("policy", "validate", str(EXAMPLE_POLICY)) == 0
    assert "valid (portfolio=example-portfolio" in capsys.readouterr().out


async def test_capabilities_and_openapi(
    env: str, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    assert await relay("capabilities") == 0
    caps = json.loads(capsys.readouterr().out)
    assert caps["database"]["available"] is True
    assert caps["voice"]["available"] is False
    assert await relay("openapi") == 0
    doc = json.loads(capsys.readouterr().out)
    assert doc["openapi"].startswith("3.")
    assert "/v1/requests/{request_id}/approval" in doc["paths"]
    target = tmp_path / "openapi.json"
    assert await relay("openapi", "--output", str(target)) == 0
    assert json.loads(target.read_text())["paths"] == doc["paths"]


async def test_missing_database_is_a_configuration_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("RELAY_DATABASE__URL", raising=False)
    assert await relay("migrate") == 2
    assert "RELAY_DATABASE__URL" in capsys.readouterr().err
