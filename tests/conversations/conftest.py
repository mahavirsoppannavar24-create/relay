"""Fixtures for conversation-package tests (PostgreSQL via ``pg_url``)."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest

from relay.storage.db import Database, DatabaseOptions
from tests.conversations.support import FixedClock, Seeded, seed_portfolio


@pytest.fixture
def clock() -> FixedClock:
    return FixedClock()


@pytest.fixture
async def db(pg_url: str) -> AsyncIterator[Database]:
    database = await Database.connect(pg_url, DatabaseOptions(max_size=12))
    try:
        yield database
    finally:
        await database.close()


@pytest.fixture
async def seeded(db: Database) -> Seeded:
    return await seed_portfolio(db)
