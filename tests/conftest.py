"""Session-wide fixtures shared by every package's tests."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator

import pytest

from tests.testkit import postgres


@pytest.fixture(scope="session")
def pg_template() -> Iterator[str]:
    if not asyncio.run(postgres.server_available()):
        if postgres.explicitly_configured():
            pytest.fail(f"RELAY_TEST_DATABASE_URL is set but unreachable: {postgres.admin_url()}")
        pytest.skip("PostgreSQL not reachable at the default test URL")
    name = asyncio.run(postgres.create_template())
    try:
        yield name
    finally:
        asyncio.run(postgres.drop(name))


@pytest.fixture
def pg_url(pg_template: str) -> Iterator[str]:
    """DSN of a fresh, fully migrated database private to this test."""
    name = asyncio.run(postgres.clone(pg_template))
    try:
        yield postgres.database_url(name)
    finally:
        asyncio.run(postgres.drop(name))
