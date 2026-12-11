"""PostgreSQL conversation store: threads, the append-only event log, rolling summaries.

Sequence allocation. Within one transaction an appender

1. locks the conversation row (``SELECT ... FOR UPDATE``),
2. filters out events whose ``event_id`` already exists (idempotent re-append),
3. advances the counter with ``UPDATE conversations SET last_seq = last_seq + n ...
   RETURNING last_seq`` and
4. inserts the new rows at ``last_seq - n + 1 .. last_seq``.

The row lock serialises appenders per conversation, and the counter and the rows commit or
roll back together, so the sequence is gap-free. The existence check happens *after* the lock
is held: under READ COMMITTED each statement sees rows committed before it started, so a
concurrent appender of the same ``event_id`` that committed first is visible and the second
returns the stored event instead of failing on the unique index.

Event ids are chosen by producers and derived (``derive_event_id``) wherever a retry is
possible -- inbox re-delivery, observer replays, reaper runs -- so every retry path converges
on the same rows.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import timedelta
from typing import Any

import asyncpg

from relay.conversations.events import ConversationOpened, NewEvent, StoredEvent
from relay.conversations.protocols import ConversationRecord
from relay.domain.clock import Clock, SystemClock
from relay.domain.enums import Channel
from relay.domain.errors import Conflict, InvalidInput, NotFound
from relay.domain.ids import derive_key, new_uuid7
from relay.domain.refs import Actor
from relay.storage.db import Connection, Database
from relay.storage.notify import Change, ChangeKind, notify_change

EVENT_ID_NAMESPACE = uuid.UUID("6f1d3c5e-2b8a-4f0e-9a51-7c3e2d4b9a10")


def derive_event_id(*parts: object) -> uuid.UUID:
    """Deterministic event id for an event that a retry may produce again."""
    return uuid.uuid5(EVENT_ID_NAMESPACE, derive_key("conversation.event", *parts))


_CONVERSATION_COLUMNS = (
    "id, portfolio_id, party_id, origin_address, status, opened_at, last_event_at, last_seq, "
    "summary, summary_through_seq"
)
_EVENT_COLUMNS = (
    "conversation_id, seq, event_id, kind, channel, actor, payload, occurred_at, recorded_at, "
    "causation_id, correlation_id"
)


def _record(row: Any) -> ConversationRecord:
    return ConversationRecord(
        id=row["id"],
        portfolio_id=row["portfolio_id"],
        party_id=row["party_id"],
        origin_address=row["origin_address"],
        status=row["status"],
        opened_at=row["opened_at"],
        last_event_at=row["last_event_at"],
        last_seq=int(row["last_seq"]),
        summary=row["summary"],
        summary_through_seq=int(row["summary_through_seq"]),
    )


def _stored(row: Any) -> StoredEvent:
    return StoredEvent.model_validate(
        {
            "conversation_id": row["conversation_id"],
            "seq": int(row["seq"]),
            "event_id": row["event_id"],
            "channel": Channel(row["channel"]),
            "actor": Actor.from_json(row["actor"]),
            "payload": row["payload"],
            "occurred_at": row["occurred_at"],
            "recorded_at": row["recorded_at"],
            "causation_id": row["causation_id"],
            "correlation_id": row["correlation_id"],
        }
    )


class PgConversationStore:
    def __init__(self, db: Database, *, clock: Clock | None = None) -> None:
        self._db = db
        self._clock = clock or SystemClock()

    @property
    def db(self) -> Database:
        return self._db

    # --- threads --------------------------------------------------------------------------

    async def open_or_continue(
        self,
        *,
        portfolio_id: uuid.UUID,
        party_id: uuid.UUID | None,
        origin_address: str,
        channel: Channel,
        continuity_window: timedelta,
        reason: str,
    ) -> tuple[ConversationRecord, bool]:
        now = self._clock.now()
        cutoff = now - continuity_window
        async with self._db.transaction() as conn:
            # Serialise thread selection per (portfolio, party) and per origin address, so
            # two near-simultaneous inbound events (an SMS arriving while the call that
            # preceded it is still being set up) cannot open two threads. Address first,
            # then party: every caller takes them in the same order.
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                f"conversation-address:{portfolio_id}:{origin_address}",
            )
            if party_id is not None:
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                    f"conversation-party:{portfolio_id}:{party_id}",
                )
                row = await conn.fetchrow(
                    f"""
                    SELECT {_CONVERSATION_COLUMNS} FROM conversations
                    WHERE portfolio_id = $1 AND party_id = $2 AND status = 'open'
                      AND last_event_at >= $3
                    ORDER BY last_event_at DESC LIMIT 1
                    """,  # noqa: S608 - constant column list
                    portfolio_id,
                    party_id,
                    cutoff,
                )
                if row is not None:
                    return _record(row), False
            # An unresolved thread from the same address: an unknown caller who dropped and
            # now texts, or a contact who has just been identified (the thread is adopted).
            row = await conn.fetchrow(
                f"""
                SELECT {_CONVERSATION_COLUMNS} FROM conversations
                WHERE portfolio_id = $1 AND origin_address = $2 AND party_id IS NULL
                  AND status = 'open' AND last_event_at >= $3
                ORDER BY last_event_at DESC LIMIT 1
                FOR UPDATE
                """,  # noqa: S608 - constant column list
                portfolio_id,
                origin_address,
                cutoff,
            )
            if row is not None:
                if party_id is None:
                    return _record(row), False
                adopted = await conn.fetchrow(
                    f"""
                    UPDATE conversations SET party_id = $2 WHERE id = $1
                    RETURNING {_CONVERSATION_COLUMNS}
                    """,  # noqa: S608 - constant column list
                    row["id"],
                    party_id,
                )
                await self._close_others(conn, portfolio_id, party_id, row["id"], now)
                return _record(adopted), False

            conversation_id = new_uuid7()
            await conn.execute(
                """
                INSERT INTO conversations (id, portfolio_id, party_id, origin_address, status,
                                           opened_at, last_event_at)
                VALUES ($1, $2, $3, $4, 'open', $5, $5)
                """,
                conversation_id,
                portfolio_id,
                party_id,
                origin_address,
                now,
            )
            if party_id is not None:
                # One open thread per party: anything older fell outside the window.
                await self._close_others(conn, portfolio_id, party_id, conversation_id, now)
            opened = NewEvent(
                event_id=derive_event_id(conversation_id, "conversation.opened"),
                channel=channel,
                actor=Actor.system("conversations"),
                occurred_at=now,
                payload=ConversationOpened(trigger_channel=channel, reason=reason),
            )
            await self.append_in(conn, conversation_id, [opened])
            row = await conn.fetchrow(
                f"SELECT {_CONVERSATION_COLUMNS} FROM conversations WHERE id = $1",  # noqa: S608
                conversation_id,
            )
            return _record(row), True

    async def _close_others(
        self,
        conn: Connection,
        portfolio_id: uuid.UUID,
        party_id: uuid.UUID,
        keep: uuid.UUID,
        now: Any,
    ) -> None:
        await conn.execute(
            """
            UPDATE conversations SET status = 'closed', closed_at = $4
            WHERE portfolio_id = $1 AND party_id = $2 AND status = 'open' AND id <> $3
            """,
            portfolio_id,
            party_id,
            keep,
            now,
        )

    async def get(self, conversation_id: uuid.UUID) -> ConversationRecord:
        async with self._db.acquire() as conn:
            row = await conn.fetchrow(
                f"SELECT {_CONVERSATION_COLUMNS} FROM conversations WHERE id = $1",  # noqa: S608
                conversation_id,
            )
        if row is None:
            raise NotFound(f"conversation {conversation_id} does not exist")
        return _record(row)

    async def attach_party(self, conversation_id: uuid.UUID, party_id: uuid.UUID) -> None:
        async with self._db.transaction() as conn:
            row = await conn.fetchrow(
                """
                UPDATE conversations SET party_id = $2
                WHERE id = $1 AND (party_id IS NULL OR party_id = $2)
                RETURNING portfolio_id
                """,
                conversation_id,
                party_id,
            )
            if row is None:
                current = await conn.fetchval(
                    "SELECT party_id FROM conversations WHERE id = $1", conversation_id
                )
                if current is None:
                    raise NotFound(f"conversation {conversation_id} does not exist")
                raise Conflict(f"conversation {conversation_id} already belongs to another party")
            await notify_change(
                conn,
                Change(ChangeKind.CONVERSATION, row["portfolio_id"], str(conversation_id)),
            )

    async def set_summary(
        self,
        conversation_id: uuid.UUID,
        summary: str,
        *,
        through_seq: int,
        expected_previous_through_seq: int,
    ) -> bool:
        if through_seq < expected_previous_through_seq:
            raise InvalidInput("a summary cannot move backwards")
        async with self._db.transaction() as conn:
            try:
                row = await conn.fetchrow(
                    """
                    UPDATE conversations SET summary = $2, summary_through_seq = $3
                    WHERE id = $1 AND summary_through_seq = $4
                    RETURNING id
                    """,
                    conversation_id,
                    summary,
                    through_seq,
                    expected_previous_through_seq,
                )
            except asyncpg.CheckViolationError as exc:
                raise InvalidInput(
                    f"through_seq {through_seq} is beyond the conversation's last event"
                ) from exc
        return row is not None

    async def conversations_needing_summary(
        self, *, min_new_events: int, limit: int = 50
    ) -> list[uuid.UUID]:
        """Open conversations with at least ``min_new_events`` events past their summary
        (input to the summary worker loop)."""
        async with self._db.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT id FROM conversations
                WHERE status = 'open' AND last_seq - summary_through_seq >= $1
                ORDER BY last_event_at DESC LIMIT $2
                """,
                min_new_events,
                limit,
            )
        return [r["id"] for r in rows]

    # --- event log ------------------------------------------------------------------------

    async def append(
        self, conversation_id: uuid.UUID, events: Sequence[NewEvent]
    ) -> list[StoredEvent]:
        async with self._db.transaction() as conn:
            return await self.append_in(conn, conversation_id, events)

    async def append_in(
        self, conn: Connection, conversation_id: uuid.UUID, events: Sequence[NewEvent]
    ) -> list[StoredEvent]:
        """``append`` inside the caller's transaction, so events can commit atomically with
        other state (outbox rows, prompt resolutions, inbox bookkeeping)."""
        if not events:
            return []
        locked = await conn.fetchrow(
            "SELECT portfolio_id FROM conversations WHERE id = $1 FOR UPDATE", conversation_id
        )
        if locked is None:
            raise NotFound(f"conversation {conversation_id} does not exist")
        ids = [e.event_id for e in events]
        existing_rows = await conn.fetch(
            f"SELECT {_EVENT_COLUMNS} FROM conversation_events WHERE event_id = ANY($1::uuid[])",  # noqa: S608
            ids,
        )
        stored: dict[uuid.UUID, StoredEvent] = {}
        for row in existing_rows:
            if row["conversation_id"] != conversation_id:
                raise Conflict(
                    f"event {row['event_id']} already belongs to conversation "
                    f"{row['conversation_id']}"
                )
            stored[row["event_id"]] = _stored(row)

        fresh: list[NewEvent] = []
        seen: set[uuid.UUID] = set(stored)
        for event in events:
            if event.event_id not in seen:
                seen.add(event.event_id)
                fresh.append(event)

        if fresh:
            last_occurred = max(e.occurred_at for e in fresh)
            last_seq = await conn.fetchval(
                """
                UPDATE conversations
                SET last_seq = last_seq + $2, last_event_at = GREATEST(last_event_at, $3)
                WHERE id = $1 RETURNING last_seq
                """,
                conversation_id,
                len(fresh),
                last_occurred,
            )
            seq = int(last_seq) - len(fresh)
            for event in fresh:
                seq += 1
                row = await conn.fetchrow(
                    f"""
                    INSERT INTO conversation_events
                        (conversation_id, seq, event_id, kind, channel, actor, payload,
                         occurred_at, causation_id, correlation_id)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                    RETURNING {_EVENT_COLUMNS}
                    """,  # noqa: S608 - constant column list
                    conversation_id,
                    seq,
                    event.event_id,
                    event.kind,
                    event.channel.value,
                    event.actor.to_json(),
                    event.payload.model_dump(mode="json"),
                    event.occurred_at,
                    event.causation_id,
                    event.correlation_id,
                )
                stored[event.event_id] = _stored(row)
            await notify_change(
                conn,
                Change(
                    ChangeKind.CONVERSATION,
                    locked["portfolio_id"],
                    str(conversation_id),
                    {"last_seq": int(last_seq)},
                ),
            )
        return [stored[e.event_id] for e in events]

    async def read(
        self, conversation_id: uuid.UUID, *, after_seq: int = 0, limit: int = 500
    ) -> list[StoredEvent]:
        async with self._db.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT {_EVENT_COLUMNS} FROM conversation_events
                WHERE conversation_id = $1 AND seq > $2 ORDER BY seq LIMIT $3
                """,  # noqa: S608 - constant column list
                conversation_id,
                after_seq,
                limit,
            )
        return [_stored(r) for r in rows]

    async def read_all(
        self, conversation_id: uuid.UUID, *, after_seq: int = 0
    ) -> list[StoredEvent]:
        out: list[StoredEvent] = []
        cursor = after_seq
        while True:
            page = await self.read(conversation_id, after_seq=cursor, limit=500)
            out.extend(page)
            if len(page) < 500:
                return out
            cursor = page[-1].seq


__all__ = ["EVENT_ID_NAMESPACE", "PgConversationStore", "derive_event_id"]
