"""PostgreSQL access (asyncpg) with explicit timeouts and JSON codecs.

Every connection gets a server-side ``statement_timeout`` so no query can hang a request or
an activity indefinitely; callers needing a different bound use ``SET LOCAL`` inside their
transaction.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, Literal

import asyncpg

type Connection = Any
"""asyncpg ships no type information; connections are typed as ``Any`` at the boundary."""

Isolation = Literal["read_committed", "repeatable_read", "serializable"]


@dataclass(frozen=True, slots=True)
class DatabaseOptions:
    min_size: int = 1
    max_size: int = 10
    statement_timeout_ms: int = 5_000
    lock_timeout_ms: int = 2_000
    connect_timeout_s: float = 5.0
    acquire_timeout_s: float = 5.0
    application_name: str = "relay"


def _json_dumps(value: object) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, default=str)


async def _init_connection(conn: Connection) -> None:
    for typename in ("json", "jsonb"):
        await conn.set_type_codec(
            typename, encoder=_json_dumps, decoder=json.loads, schema="pg_catalog"
        )


class Database:
    def __init__(self, pool: Any, options: DatabaseOptions) -> None:
        self._pool = pool
        self._options = options

    @classmethod
    async def connect(cls, dsn: str, options: DatabaseOptions | None = None) -> Database:
        opts = options or DatabaseOptions()
        pool = await asyncpg.create_pool(
            dsn,
            min_size=opts.min_size,
            max_size=opts.max_size,
            timeout=opts.connect_timeout_s,
            init=_init_connection,
            server_settings={
                "application_name": opts.application_name,
                "statement_timeout": str(opts.statement_timeout_ms),
                "lock_timeout": str(opts.lock_timeout_ms),
                "idle_in_transaction_session_timeout": "60000",
            },
        )
        return cls(pool, opts)

    async def close(self) -> None:
        await self._pool.close()

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[Connection]:
        async with self._pool.acquire(timeout=self._options.acquire_timeout_s) as conn:
            yield conn

    @asynccontextmanager
    async def transaction(
        self, *, isolation: Isolation = "read_committed", readonly: bool = False
    ) -> AsyncIterator[Connection]:
        async with self.acquire() as conn, conn.transaction(isolation=isolation, readonly=readonly):
            yield conn


async def connect_single(dsn: str, *, timeout_s: float = 5.0) -> Connection:
    """A standalone connection with JSON codecs (migrations, CLI tools)."""
    conn = await asyncpg.connect(dsn, timeout=timeout_s)
    await _init_connection(conn)
    return conn
