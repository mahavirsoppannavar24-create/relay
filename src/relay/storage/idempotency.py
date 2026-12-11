"""Idempotency records for operations whose provider offers no idempotency of its own.

Protocol (per ``(scope, key)``):

1. ``begin`` -- atomically either creates an ``in_progress`` record holding a short lock,
   returns the stored response of a ``completed`` record, or reports that another worker
   holds the lock. A record whose lock expired (the previous holder crashed) is taken over.
2. perform the side effect (the caller must make the side effect itself safe to repeat, or
   reconcile first: a takeover means a previous attempt may have partly happened);
3. ``complete`` -- stores the response; later ``begin`` calls return it.

Reusing a key with a different request hash raises ``IdempotencyConflict``.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum

from relay.domain.errors import Conflict, IdempotencyConflict
from relay.domain.jsontypes import JsonValue
from relay.storage.db import Connection


class BeginState(StrEnum):
    NEW = "new"
    TAKEOVER = "takeover"
    """A previous holder's lock expired; the side effect may have partially happened."""
    COMPLETED = "completed"
    BUSY = "busy"


@dataclass(frozen=True, slots=True)
class BeginResult:
    state: BeginState
    response: JsonValue = None


async def begin(
    conn: Connection,
    scope: str,
    key: str,
    request_hash: str,
    *,
    lock_for: timedelta = timedelta(seconds=60),
    retain_for: timedelta = timedelta(days=7),
) -> BeginResult:
    row = await conn.fetchrow(
        """
        INSERT INTO idempotency_keys (scope, key, request_hash, state, locked_until, expires_at)
        VALUES ($1, $2, $3, 'in_progress', now() + $4::interval, now() + $5::interval)
        ON CONFLICT (scope, key) DO NOTHING
        RETURNING 1 AS inserted
        """,
        scope,
        key,
        request_hash,
        lock_for,
        retain_for,
    )
    if row is not None:
        return BeginResult(BeginState.NEW)
    existing = await conn.fetchrow(
        """
        SELECT request_hash, state, response, locked_until < now() AS expired
        FROM idempotency_keys WHERE scope = $1 AND key = $2 FOR UPDATE
        """,
        scope,
        key,
    )
    if existing is None:
        raise Conflict(f"idempotency record {scope}/{key} vanished concurrently")
    if existing["request_hash"] != request_hash:
        raise IdempotencyConflict(f"idempotency key {key!r} reused with a different request")
    if existing["state"] == "completed":
        return BeginResult(BeginState.COMPLETED, existing["response"])
    if not existing["expired"]:
        return BeginResult(BeginState.BUSY)
    await conn.execute(
        """
        UPDATE idempotency_keys SET locked_until = now() + $3::interval
        WHERE scope = $1 AND key = $2
        """,
        scope,
        key,
        lock_for,
    )
    return BeginResult(BeginState.TAKEOVER)


async def complete(conn: Connection, scope: str, key: str, response: JsonValue) -> None:
    status = await conn.execute(
        """
        UPDATE idempotency_keys
        SET state = 'completed', response = $3, completed_at = now(), locked_until = NULL
        WHERE scope = $1 AND key = $2
        """,
        scope,
        key,
        response,
    )
    if status != "UPDATE 1":
        raise Conflict(f"idempotency record {scope}/{key} does not exist")
