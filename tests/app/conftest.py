"""Fixtures for the API tests: the real application (lifespan included) on a fresh
PostgreSQL database, the test OIDC issuer, and a recording workflow gateway."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from relay.app.api import create_app
from relay.app.state import AppState
from relay.app.wiring import Overrides
from relay.config.settings import Settings
from relay.domain.errors import NotFound
from relay.storage.db import Database
from relay.workflows.contracts import (
    ApprovalDecision,
    AssignVendorCommand,
    CancelCommand,
    CommandResult,
    EmergencyAck,
    RequestSnapshot,
    RescheduleCommand,
)
from tests.app.oidc import AUDIENCE, ISSUER, TestIssuer
from tests.conversations.support import FakeGateway, Seeded, seed_portfolio


class RecordingGateway(FakeGateway):
    """Workflow gateway double for the operator API: records commands and, like Temporal's
    update ids, applies each ``command_id`` once and returns the first result on repeats."""

    def __init__(self) -> None:
        super().__init__()
        self.commands: list[tuple[str, str, Any]] = []
        self.applied: dict[str, CommandResult] = {}
        self.next_result = CommandResult(True, "sourcing", "approved")
        self.fail_next: Exception | None = None
        self.snapshots: dict[str, RequestSnapshot | Exception] = {}
        self.snapshot_calls = 0

    async def _command(self, name: str, request_id: str, cmd: Any) -> CommandResult:
        self.commands.append((name, request_id, cmd))
        if self.fail_next is not None:
            exc, self.fail_next = self.fail_next, None
            raise exc
        return self.applied.setdefault(cmd.command_id, self.next_result)

    async def decide_approval(self, request_id: str, decision: ApprovalDecision) -> CommandResult:
        return await self._command("decide_approval", request_id, decision)

    async def acknowledge_emergency(self, request_id: str, ack: EmergencyAck) -> CommandResult:
        return await self._command("acknowledge_emergency", request_id, ack)

    async def cancel(self, request_id: str, command: CancelCommand) -> CommandResult:
        return await self._command("cancel", request_id, command)

    async def reschedule(self, request_id: str, command: RescheduleCommand) -> CommandResult:
        return await self._command("reschedule", request_id, command)

    async def assign_vendor(self, request_id: str, command: AssignVendorCommand) -> CommandResult:
        return await self._command("assign_vendor", request_id, command)

    async def snapshot(self, request_id: str) -> RequestSnapshot:
        self.snapshot_calls += 1
        found = self.snapshots.get(request_id)
        if found is None:
            raise NotFound(request_id)
        if isinstance(found, Exception):
            raise found
        return found


@dataclass
class Api:
    app: FastAPI
    client: httpx.AsyncClient
    issuer: TestIssuer
    gateway: RecordingGateway
    db: Database
    seeded: Seeded
    other_portfolio: uuid.UUID
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def state(self) -> AppState:
        state: AppState = self.app.state.relay
        return state

    def auth(self, *roles: str, **kwargs: Any) -> dict[str, str]:
        return self.issuer.bearer(roles or ("viewer",), **kwargs)

    async def audit(self, action: str | None = None) -> list[Any]:
        async with self.db.acquire() as conn:
            return list(
                await conn.fetch(
                    "SELECT * FROM audit_log WHERE $1::text IS NULL OR action = $1 ORDER BY id",
                    action,
                )
            )


def api_settings(pg_url: str, **sections: Any) -> Settings:
    base: dict[str, Any] = {
        "database": {"url": pg_url},
        "oidc": {"issuer": ISSUER, "audience": AUDIENCE},
    }
    base.update(sections)
    return Settings(**base)


@pytest.fixture
async def api(pg_url: str) -> AsyncIterator[Api]:
    issuer = TestIssuer()
    gateway = RecordingGateway()
    app = create_app(
        api_settings(pg_url), overrides=Overrides(gateway=gateway), oidc_http=issuer.http()
    )
    db = await Database.connect(pg_url)
    try:
        seeded = await seed_portfolio(db)
        other = uuid.uuid4()
        async with db.acquire() as conn:
            await conn.execute(
                "INSERT INTO portfolios (id, slug, display_name) "
                "VALUES ($1, 'other-portfolio', 'Other')",
                other,
            )
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://testserver"
            ) as client,
        ):
            yield Api(app, client, issuer, gateway, db, seeded, other)
    finally:
        await db.close()
