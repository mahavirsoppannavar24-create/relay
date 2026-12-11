"""Staff notices: the person accountable for unhandled conversations is told to step in.

Three paths promise a resident that a person will follow up, and each must actually reach
one:

* the dialogue model calls ``request_human_callback`` (``relay.agent.tools``);
* the text responder gives up on a message (model unavailable or refusing, empty output,
  tool loop not converging, a tool failing for infrastructure reasons) and sends the
  holding reply (``relay.agent.responder``);
* the inbox router cannot use the text responder at all (not configured, provider error)
  and sends its own holding reply (``relay.conversations.router``).

Each records a ``handoff.requested`` event (the operator API lists them) and calls
``notify_staff`` in the same transaction, so a recorded promise always has its notice.

Recipient. The first contact of the policy's SLA escalation chain, by SMS, else e-mail,
else the pager: the person who answers for requests nobody is handling.

Volume. Anyone who can text the number reaches these paths, and during a model outage
every message would, so notices are bounded per conversation: each notice's outbox key is
derived from the conversation and the previous notice's outbox id (a chain), and a new one
is only made when the latest is older than the cooldown. Concurrent or retried callers
compute the same key and the outbox's unique key admits one row. Within the cooldown the
earlier notice stands; the handoff event is still recorded, so the operator queue shows
every message that is waiting.

Content. Notices carry who (a matched resident with their unit, or an explicit
"UNVERIFIED" label), how to reach them and the conversation id -- never the message text,
which the sender controls and which belongs in the console, not in staff SMS.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta

from relay.domain.enums import OutboxChannel
from relay.domain.ids import derive_key
from relay.integrations.delivery.protocol import (
    EmailPayload,
    NewOutboxMessage,
    PagePayload,
    SmsPayload,
)
from relay.policy.model import Policy
from relay.storage.db import Connection
from relay.storage.outbox import enqueue

STAFF_NOTICE_NAMESPACE = "agent.callback"
"""Outbox key namespace of the notice chain (the name predates the other two paths; existing
rows keep counting towards the cooldown)."""
STAFF_NOTICE_COOLDOWN = timedelta(hours=4)
UNVERIFIED_SENDER = "an UNVERIFIED contact (not matched to any resident)"


@dataclass(frozen=True, slots=True)
class StaffNotice:
    outbox_id: uuid.UUID
    idempotency_key: str
    created: bool
    """``False`` when a notice within the cooldown already covers the conversation."""
    requested_at: datetime


def describe_sender(
    display_name: str | None, unit_label: str | None, property_label: str | None
) -> str:
    """How a notice names the sender; unmatched senders are labelled as unverified."""
    if display_name is None:
        return UNVERIFIED_SENDER
    if unit_label is not None and property_label is not None:
        return f"{display_name} ({unit_label}, {property_label})"
    return f"{display_name} (unit not confirmed)"


async def notify_staff(
    conn: Connection,
    *,
    policy: Policy,
    portfolio_id: uuid.UUID,
    conversation_id: uuid.UUID,
    summary: str,
    subject: str,
    urgent: bool = False,
    cooldown: timedelta = STAFF_NOTICE_COOLDOWN,
) -> StaffNotice:
    """Enqueue a notice to ``sla.escalation_chain[0]`` unless one for this conversation is
    younger than ``cooldown``. Must run inside the caller's transaction, together with the
    ``handoff.requested`` event it accompanies."""
    if cooldown <= timedelta(0):
        raise ValueError("cooldown must be positive")
    latest = await conn.fetchrow(
        """
        SELECT id, idempotency_key, created_at, now() - created_at < $3 AS recent
        FROM outbox
        WHERE conversation_id = $1 AND idempotency_key LIKE $2
        ORDER BY created_at DESC, id DESC
        LIMIT 1
        """,
        conversation_id,
        f"{STAFF_NOTICE_NAMESPACE}/%",
        cooldown,
    )
    if latest is not None and latest["recent"]:
        return StaffNotice(latest["id"], latest["idempotency_key"], False, latest["created_at"])
    previous = str(latest["id"]) if latest is not None else "first"
    key = derive_key(STAFF_NOTICE_NAMESPACE, str(conversation_id), previous)
    message = _message(
        policy,
        portfolio_id=portfolio_id,
        conversation_id=conversation_id,
        key=key,
        summary=summary,
        subject=subject,
        urgent=urgent,
    )
    result = await enqueue(conn, message)
    requested_at = await conn.fetchval("SELECT created_at FROM outbox WHERE id = $1", result.id)
    return StaffNotice(result.id, key, result.created, requested_at)


def _message(
    policy: Policy,
    *,
    portfolio_id: uuid.UUID,
    conversation_id: uuid.UUID,
    key: str,
    summary: str,
    subject: str,
    urgent: bool,
) -> NewOutboxMessage:
    contact_name = policy.sla.escalation_chain[0].contact
    contact = policy.contacts[contact_name]
    if contact.sms:
        return NewOutboxMessage(
            portfolio_id=portfolio_id,
            idempotency_key=key,
            channel=OutboxChannel.SMS,
            recipient=contact.sms,
            payload=SmsPayload(to=contact.sms, body=summary[:1600]),
            conversation_id=conversation_id,
            urgent=urgent,
        )
    if contact.email:
        return NewOutboxMessage(
            portfolio_id=portfolio_id,
            idempotency_key=key,
            channel=OutboxChannel.EMAIL,
            recipient=contact.email,
            payload=EmailPayload(to=contact.email, subject=subject[:998], text=summary),
            conversation_id=conversation_id,
            urgent=urgent,
        )
    return NewOutboxMessage(
        portfolio_id=portfolio_id,
        idempotency_key=key,
        channel=OutboxChannel.PAGE,
        recipient=contact_name,
        payload=PagePayload(
            dedup_key=key[:255],
            severity="urgent" if urgent else "routine",
            summary=summary[:1024],
            contact=contact_name,
        ),
        conversation_id=conversation_id,
        urgent=urgent,
    )


__all__ = [
    "STAFF_NOTICE_COOLDOWN",
    "STAFF_NOTICE_NAMESPACE",
    "UNVERIFIED_SENDER",
    "StaffNotice",
    "describe_sender",
    "notify_staff",
]
