"""Change notifications for live views (operator console server-sent events).

Writers of projections and logs call ``notify_change`` inside the transaction that made the
change; PostgreSQL delivers the notification only if that transaction commits. The API
process LISTENs on ``CHANGES_CHANNEL`` and fans notifications out to SSE subscribers, which
then re-read the changed entity through the normal API. Notifications are hints: they carry
identifiers only (no personal data) and may be coalesced or missed by a disconnected
listener, so subscribers re-synchronise by re-reading on reconnect.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum

from relay.domain.ids import canonical_json
from relay.storage.db import Connection

CHANGES_CHANNEL = "relay_changes"
_MAX_PAYLOAD_BYTES = 7900  # PostgreSQL's limit is 8000 bytes


class ChangeKind(StrEnum):
    REQUEST = "request"
    CONVERSATION = "conversation"
    CALL = "call"
    OUTBOX = "outbox"
    POLICY = "policy"


@dataclass(frozen=True, slots=True)
class Change:
    kind: ChangeKind
    portfolio_id: uuid.UUID
    entity_id: str
    detail: Mapping[str, str | int] = field(default_factory=dict)


def encode_change(change: Change) -> str:
    payload = canonical_json(
        {
            "kind": change.kind.value,
            "portfolio_id": str(change.portfolio_id),
            "id": change.entity_id,
            "detail": dict(change.detail),
        }
    )
    if len(payload.encode()) > _MAX_PAYLOAD_BYTES:
        raise ValueError("change notification payload too large; send identifiers only")
    return payload


def decode_change(payload: str) -> Change:
    data = json.loads(payload)
    detail = data.get("detail") or {}
    if not isinstance(detail, dict):
        raise ValueError("change detail must be an object")
    return Change(
        kind=ChangeKind(data["kind"]),
        portfolio_id=uuid.UUID(data["portfolio_id"]),
        entity_id=str(data["id"]),
        detail={str(k): v for k, v in detail.items() if isinstance(v, str | int)},
    )


async def notify_change(conn: Connection, change: Change) -> None:
    """Queue a notification; delivered when the surrounding transaction commits."""
    await conn.execute("SELECT pg_notify($1, $2)", CHANGES_CHANNEL, encode_change(change))
