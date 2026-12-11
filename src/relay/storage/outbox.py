"""Transactional outbox: enqueue side (shared by every producer).

The dispatcher (claiming, leasing, retries, reconciliation) is a separate module owned by the
delivery package; this module only defines how rows enter the outbox, because enqueueing must
happen inside the producer's own transaction.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from relay.domain.ids import new_uuid7
from relay.integrations.delivery.protocol import NewOutboxMessage
from relay.storage.db import Connection


@dataclass(frozen=True, slots=True)
class EnqueueResult:
    id: uuid.UUID
    created: bool
    """False when a row with the same idempotency key already existed (no new message)."""


async def enqueue(conn: Connection, message: NewOutboxMessage) -> EnqueueResult:
    """Insert ``message`` unless its idempotency key is already present.

    Must be called inside the transaction that makes the message necessary. Re-enqueueing
    with the same key is a no-op that returns the existing row id, which makes activity
    retries and inbox re-processing safe.
    """
    new_id = new_uuid7()
    row = await conn.fetchrow(
        """
        INSERT INTO outbox (id, portfolio_id, idempotency_key, channel, recipient, payload,
                            conversation_id, request_id, urgent, not_before, next_attempt_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9,
                COALESCE($10, now()), COALESCE($10, now()))
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING id
        """,
        new_id,
        message.portfolio_id,
        message.idempotency_key,
        message.channel.value,
        message.recipient,
        message.payload.model_dump(mode="json"),
        message.conversation_id,
        message.request_id,
        message.urgent,
        message.not_before,
    )
    if row is not None:
        return EnqueueResult(id=row["id"], created=True)
    existing = await conn.fetchval(
        "SELECT id FROM outbox WHERE idempotency_key = $1", message.idempotency_key
    )
    if existing is None:  # pragma: no cover - conflict implies the row exists
        raise RuntimeError("outbox conflict without an existing row")
    return EnqueueResult(id=existing, created=False)
