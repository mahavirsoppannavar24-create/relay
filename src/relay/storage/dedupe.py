"""At-most-once processing of provider callbacks that are not inbound messages."""

from __future__ import annotations

from relay.storage.db import Connection


async def first_delivery(conn: Connection, provider: str, event_key: str) -> bool:
    """Record ``(provider, event_key)``; True if this is the first time it was seen.

    Call inside the transaction that applies the callback's effect so a crash between
    "seen" and "applied" cannot lose the effect.
    """
    row = await conn.fetchrow(
        """
        INSERT INTO inbound_dedupe (provider, event_key) VALUES ($1, $2)
        ON CONFLICT DO NOTHING RETURNING 1 AS inserted
        """,
        provider,
        event_key,
    )
    return row is not None
