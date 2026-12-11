"""Transactional inbox: the write side used by inbound webhook handlers.

A webhook handler's only durable work is ``record_inbound`` (after signature verification):
the provider's message id is the uniqueness key, so provider retries are absorbed here and
the handler can acknowledge immediately. Routing happens later in the inbox processor.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime

from relay.domain.enums import Channel
from relay.domain.ids import new_uuid7
from relay.storage.db import Connection


@dataclass(frozen=True, slots=True)
class InboundMessage:
    portfolio_id: uuid.UUID
    provider: str
    provider_message_id: str
    channel: Channel
    from_address: str
    to_address: str
    body: str
    subject: str | None = None
    media: list[dict[str, str]] = field(default_factory=list)
    received_at: datetime | None = None
    sender_verified: bool = True
    """False for an e-mail whose From address the receiving provider could not authenticate
    (no aligned SPF or DKIM pass). SMS senders come from the carrier and stay True."""
    sender_auth: str | None = None
    """The provider's authentication verdict, address-free, for audit."""

    def __post_init__(self) -> None:
        if self.channel not in (Channel.SMS, Channel.EMAIL):
            raise ValueError("inbound messages are SMS or email")


@dataclass(frozen=True, slots=True)
class RecordResult:
    id: uuid.UUID
    created: bool
    """False when the provider re-delivered a message already recorded."""


async def record_inbound(conn: Connection, msg: InboundMessage) -> RecordResult:
    row = await conn.fetchrow(
        """
        INSERT INTO inbound_messages (id, portfolio_id, provider, provider_message_id, channel,
                                      from_address, to_address, subject, body, media,
                                      received_at, sender_verified, sender_auth)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, COALESCE($11, now()), $12, $13)
        ON CONFLICT (provider, provider_message_id) DO NOTHING
        RETURNING id
        """,
        new_uuid7(),
        msg.portfolio_id,
        msg.provider,
        msg.provider_message_id,
        msg.channel.value,
        msg.from_address,
        msg.to_address,
        msg.subject,
        msg.body,
        msg.media,
        msg.received_at,
        msg.sender_verified,
        msg.sender_auth,
    )
    if row is not None:
        return RecordResult(id=row["id"], created=True)
    existing = await conn.fetchval(
        "SELECT id FROM inbound_messages WHERE provider = $1 AND provider_message_id = $2",
        msg.provider,
        msg.provider_message_id,
    )
    return RecordResult(id=existing, created=False)
