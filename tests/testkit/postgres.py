"""Throwaway PostgreSQL databases for integration tests.

A migrated template database is created once per test session; each test gets its own
database cloned from it (``CREATE DATABASE ... TEMPLATE``), so tests are isolated and fast.
All databases are prefixed ``relay_test_`` and dropped at the end.

``RELAY_TEST_DATABASE_URL`` names the admin connection (default: local server, user
``postgres``). If it is unset and the default server is unreachable, postgres-marked tests
are skipped; if it is set explicitly and unreachable, they fail.
"""

from __future__ import annotations

import os
import uuid
from urllib.parse import urlsplit, urlunsplit

import asyncpg

from relay.storage.db import connect_single
from relay.storage.migrate import apply_migrations

DEFAULT_ADMIN_URL = "postgresql://postgres@127.0.0.1:5432/postgres"
PREFIX = "relay_test_"


def admin_url() -> str:
    return os.environ.get("RELAY_TEST_DATABASE_URL", DEFAULT_ADMIN_URL)


def explicitly_configured() -> bool:
    return "RELAY_TEST_DATABASE_URL" in os.environ


def database_url(name: str) -> str:
    parts = urlsplit(admin_url())
    return urlunsplit(parts._replace(path=f"/{name}"))


async def _admin_execute(sql: str) -> None:
    conn = await asyncpg.connect(admin_url(), timeout=5)
    try:
        await conn.execute(sql)
    finally:
        await conn.close()


async def server_available() -> bool:
    try:
        conn = await asyncpg.connect(admin_url(), timeout=3)
    except (OSError, asyncpg.PostgresError):
        return False
    await conn.close()
    return True


async def create_template() -> str:
    name = f"{PREFIX}tpl_{uuid.uuid4().hex[:12]}"
    await _admin_execute(f'CREATE DATABASE "{name}"')
    conn = await connect_single(database_url(name))
    try:
        await apply_migrations(conn)
    finally:
        await conn.close()
    return name


async def clone(template: str) -> str:
    name = f"{PREFIX}{uuid.uuid4().hex[:16]}"
    await _admin_execute(f'CREATE DATABASE "{name}" TEMPLATE "{template}"')
    return name


async def drop(name: str) -> None:
    if not name.startswith(PREFIX):
        raise ValueError(f"refusing to drop non-test database {name!r}")
    await _admin_execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
