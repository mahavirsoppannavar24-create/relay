"""Fixtures and test doubles for the messaging-integrations tests.

Everything named ``Fake*`` / ``Scripted*`` here is a test double; production code has no
simulated providers.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from relay.domain.enums import OutboxChannel, Severity
from relay.domain.errors import CapabilityUnavailable, ProviderError
from relay.integrations.delivery.protocol import (
    DeliveryReceipt,
    EmailPayload,
    NewOutboxMessage,
    OutboxItem,
    PagePayload,
    SmsPayload,
)
from relay.storage.db import Database, DatabaseOptions
from relay.storage.outbox import enqueue


class FakeClock:
    """Manually advanced wall clock (starts slightly ahead of real time so that rows the
    database stamps with ``now()`` are immediately eligible)."""

    def __init__(self, start: datetime | None = None) -> None:
        self._now = start or (datetime.now(UTC) + timedelta(seconds=1))
        self._mono = 0.0

    def now(self) -> datetime:
        return self._now

    def monotonic(self) -> float:
        return self._mono

    def advance(self, seconds: float) -> None:
        self._now += timedelta(seconds=seconds)
        self._mono += seconds


type Outcome = DeliveryReceipt | BaseException | Callable[[OutboxItem], Any]


@dataclass
class ScriptedDeliverer:
    """Deliverer double: returns scripted outcomes in order (then the default) and records
    every call. ``lookups`` scripts ``find_previous_delivery`` the same way."""

    channel: OutboxChannel = OutboxChannel.SMS
    provider: str = "scripted"
    idempotent_retries: bool = False
    outcomes: list[Outcome] = field(default_factory=list)
    lookups: list[DeliveryReceipt | BaseException | None] = field(default_factory=list)
    delay_s: float = 0.0
    lookup_delay_s: float = 0.0
    calls: list[OutboxItem] = field(default_factory=list)
    lookup_calls: list[OutboxItem] = field(default_factory=list)

    async def deliver(self, item: OutboxItem) -> DeliveryReceipt:
        self.calls.append(item)
        if self.delay_s:
            await asyncio.sleep(self.delay_s)
        outcome: Outcome = (
            self.outcomes.pop(0)
            if self.outcomes
            else DeliveryReceipt(provider=self.provider, provider_message_id=f"m-{item.id}")
        )
        if isinstance(outcome, BaseException):
            raise outcome
        if isinstance(outcome, DeliveryReceipt):
            return outcome
        result = outcome(item)
        if isinstance(result, BaseException):
            raise result
        assert isinstance(result, DeliveryReceipt)
        return result

    async def find_previous_delivery(self, item: OutboxItem) -> DeliveryReceipt | None:
        self.lookup_calls.append(item)
        if self.lookup_delay_s:
            await asyncio.sleep(self.lookup_delay_s)
        if not self.lookups:
            raise CapabilityUnavailable("scripted", "no lookup scripted")
        result = self.lookups.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result


def retryable(message: str = "HTTP 503") -> ProviderError:
    return ProviderError("scripted", message, status=503, retryable=True)


def ambiguous(message: str = "ReadTimeout after the request was sent") -> ProviderError:
    return ProviderError("scripted", message, retryable=True, ambiguous=True)


def permanent(message: str = "HTTP 400 code 21211") -> ProviderError:
    return ProviderError("scripted", message, status=400, provider_code="21211")


@pytest.fixture
async def db(pg_url: str) -> AsyncIterator[Database]:
    database = await Database.connect(pg_url, DatabaseOptions(min_size=1, max_size=8))
    try:
        yield database
    finally:
        await database.close()


@pytest.fixture
async def portfolio_id(db: Database) -> uuid.UUID:
    pid = uuid.uuid4()
    async with db.transaction() as conn:
        await conn.execute(
            "INSERT INTO portfolios (id, slug, display_name) VALUES ($1, $2, 'Example')",
            pid,
            f"example-{pid.hex[:8]}",
        )
    return pid


async def enqueue_sms(
    db: Database,
    portfolio_id: uuid.UUID,
    key: str,
    *,
    body: str = "Your repair is scheduled.",
    urgent: bool = False,
) -> uuid.UUID:
    async with db.transaction() as conn:
        result = await enqueue(
            conn,
            NewOutboxMessage(
                portfolio_id=portfolio_id,
                idempotency_key=key,
                channel=OutboxChannel.SMS,
                recipient="+15555550100",
                payload=SmsPayload(to="+15555550100", body=body),
                urgent=urgent,
            ),
        )
    return result.id


async def enqueue_email(db: Database, portfolio_id: uuid.UUID, key: str) -> uuid.UUID:
    async with db.transaction() as conn:
        result = await enqueue(
            conn,
            NewOutboxMessage(
                portfolio_id=portfolio_id,
                idempotency_key=key,
                channel=OutboxChannel.EMAIL,
                recipient="tenant@example.org",
                payload=EmailPayload(
                    to="tenant@example.org", subject="Your request", text="Update."
                ),
            ),
        )
    return result.id


async def enqueue_page(db: Database, portfolio_id: uuid.UUID, key: str) -> uuid.UUID:
    async with db.transaction() as conn:
        result = await enqueue(
            conn,
            NewOutboxMessage(
                portfolio_id=portfolio_id,
                idempotency_key=key,
                channel=OutboxChannel.PAGE,
                recipient="on-call",
                payload=PagePayload(
                    dedup_key=key, severity=Severity.EMERGENCY, summary="Gas smell", contact="ops"
                ),
                urgent=True,
            ),
        )
    return result.id


async def outbox_row(db: Database, outbox_id: uuid.UUID) -> Any:
    async with db.acquire() as conn:
        return await conn.fetchrow("SELECT * FROM outbox WHERE id = $1", outbox_id)
