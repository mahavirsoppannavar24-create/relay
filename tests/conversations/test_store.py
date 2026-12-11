"""Conversation store: gap-free sequencing under concurrency, idempotent append, continuity
and the summary compare-and-set."""

from __future__ import annotations

import asyncio
import uuid
from datetime import timedelta

import pytest

from relay.conversations.events import NewEvent, UserUtterance
from relay.conversations.protocols import ConversationRecord
from relay.conversations.store import PgConversationStore, derive_event_id
from relay.domain.enums import ActorKind, Channel
from relay.domain.errors import Conflict, InvalidInput
from relay.domain.refs import Actor
from relay.storage.db import Database
from tests.conversations.support import FixedClock, Seeded, seed_tenant

pytestmark = pytest.mark.postgres

CALLER = "+15555550142"


def utterance(event_id: uuid.UUID, text: str, clock: FixedClock) -> NewEvent:
    return NewEvent(
        event_id=event_id,
        channel=Channel.VOICE,
        actor=Actor(ActorKind.TENANT, "caller"),
        occurred_at=clock.now(),
        payload=UserUtterance(turn_id=text, text=text, endpoint_reason="provider"),
    )


async def open_conversation(
    store: PgConversationStore, seeded: Seeded, *, party: uuid.UUID | None = None
) -> uuid.UUID:
    record, created = await store.open_or_continue(
        portfolio_id=seeded.portfolio_id,
        party_id=party,
        origin_address=CALLER,
        channel=Channel.VOICE,
        continuity_window=timedelta(days=7),
        reason="test",
    )
    assert created
    return record.id


async def test_concurrent_appenders_produce_gap_free_sequences(
    db: Database, seeded: Seeded, clock: FixedClock
) -> None:
    store = PgConversationStore(db, clock=clock)
    cid = await open_conversation(store, seeded)

    async def appender(task: int) -> list[int]:
        seqs = []
        for i in range(10):
            event_id = derive_event_id("concurrency", task, i)
            stored = await store.append(cid, [utterance(event_id, f"t{task}-{i}", clock)])
            # Re-appending the same event concurrently with other writers changes nothing.
            again = await store.append(cid, [utterance(event_id, f"t{task}-{i}", clock)])
            assert again[0].seq == stored[0].seq
            seqs.append(stored[0].seq)
        return seqs

    results = await asyncio.gather(*(appender(t) for t in range(20)))

    events = await store.read_all(cid)
    assert [e.seq for e in events] == list(range(1, 202))  # conversation.opened + 200
    assert (await store.get(cid)).last_seq == 201
    for task, seqs in enumerate(results):
        assert seqs == sorted(seqs), f"task {task} saw its own appends out of order"
    texts = [e.payload.text for e in events[1:] if isinstance(e.payload, UserUtterance)]
    assert len(set(texts)) == 200


async def test_append_is_idempotent_by_event_id(
    db: Database, seeded: Seeded, clock: FixedClock
) -> None:
    store = PgConversationStore(db, clock=clock)
    cid = await open_conversation(store, seeded)
    a, b, c = (derive_event_id("idem", n) for n in "abc")

    first = await store.append(cid, [utterance(a, "a", clock), utterance(b, "b", clock)])
    assert [e.seq for e in first] == [2, 3]
    # A retried batch that also carries a new event: old ones come back unchanged, the new
    # one gets the next number, duplicates inside the batch collapse.
    second = await store.append(
        cid, [utterance(b, "b", clock), utterance(c, "c", clock), utterance(c, "c", clock)]
    )
    assert [e.seq for e in second] == [3, 4, 4]
    assert (await store.get(cid)).last_seq == 4

    # Concurrent duplicate appends of one fresh event: exactly one row.
    d = derive_event_id("idem", "d")
    racers = await asyncio.gather(
        *(store.append(cid, [utterance(d, "d", clock)]) for _ in range(8))
    )
    assert {r[0].seq for r in racers} == {5}
    assert (await store.get(cid)).last_seq == 5


async def test_event_id_owned_by_another_conversation_is_a_conflict(
    db: Database, seeded: Seeded, clock: FixedClock
) -> None:
    store = PgConversationStore(db, clock=clock)
    first = await open_conversation(store, seeded)
    party = await seed_tenant(db, seeded.portfolio_id, name="Ana Ruiz", phone="+15555550111")
    second, _ = await store.open_or_continue(
        portfolio_id=seeded.portfolio_id,
        party_id=party,
        origin_address="+15555550111",
        channel=Channel.SMS,
        continuity_window=timedelta(days=7),
        reason="test",
    )
    event_id = derive_event_id("shared")
    await store.append(first, [utterance(event_id, "x", clock)])
    with pytest.raises(Conflict):
        await store.append(second.id, [utterance(event_id, "x", clock)])


async def test_party_conversation_continues_within_window_only(
    db: Database, seeded: Seeded, clock: FixedClock
) -> None:
    store = PgConversationStore(db, clock=clock)
    party = await seed_tenant(db, seeded.portfolio_id, name="Ana Ruiz", phone="+15555550111")

    async def open_for(channel: Channel) -> tuple[ConversationRecord, bool]:
        return await store.open_or_continue(
            portfolio_id=seeded.portfolio_id,
            party_id=party,
            origin_address="+15555550111",
            channel=channel,
            continuity_window=timedelta(days=7),
            reason="test",
        )

    first, created = await open_for(Channel.VOICE)
    assert created
    clock.advance(timedelta(days=6))
    again, created = await open_for(Channel.SMS)
    assert (again.id, created) == (first.id, False)

    clock.advance(timedelta(days=8))
    later, created = await open_for(Channel.SMS)
    assert created
    assert later.id != first.id
    assert (await store.get(first.id)).status == "closed"


async def test_unknown_caller_continues_by_origin_address_and_is_adopted_once_resolved(
    db: Database, seeded: Seeded, clock: FixedClock
) -> None:
    store = PgConversationStore(db, clock=clock)
    window = timedelta(days=7)
    call, created = await store.open_or_continue(
        portfolio_id=seeded.portfolio_id,
        party_id=None,
        origin_address=CALLER,
        channel=Channel.VOICE,
        continuity_window=window,
        reason="inbound_call",
    )
    assert created
    clock.advance(timedelta(minutes=5))
    text, created = await store.open_or_continue(
        portfolio_id=seeded.portfolio_id,
        party_id=None,
        origin_address=CALLER,
        channel=Channel.SMS,
        continuity_window=window,
        reason="inbound_sms",
    )
    assert (text.id, created) == (call.id, False)

    other, created = await store.open_or_continue(
        portfolio_id=seeded.portfolio_id,
        party_id=None,
        origin_address="+15555550143",
        channel=Channel.SMS,
        continuity_window=window,
        reason="inbound_sms",
    )
    assert created
    assert other.id != call.id

    party = await seed_tenant(db, seeded.portfolio_id, name="Lee Park", phone=CALLER)
    adopted, created = await store.open_or_continue(
        portfolio_id=seeded.portfolio_id,
        party_id=party,
        origin_address=CALLER,
        channel=Channel.SMS,
        continuity_window=window,
        reason="inbound_sms",
    )
    assert (adopted.id, created, adopted.party_id) == (call.id, False, party)

    someone_else = await seed_tenant(
        db, seeded.portfolio_id, name="Someone Else", phone="+15555550144"
    )
    with pytest.raises(Conflict):
        await store.attach_party(call.id, someone_else)


async def test_concurrent_open_for_one_address_creates_one_conversation(
    db: Database, seeded: Seeded, clock: FixedClock
) -> None:
    store = PgConversationStore(db, clock=clock)
    results = await asyncio.gather(
        *(
            store.open_or_continue(
                portfolio_id=seeded.portfolio_id,
                party_id=None,
                origin_address=CALLER,
                channel=Channel.SMS,
                continuity_window=timedelta(days=7),
                reason="race",
            )
            for _ in range(6)
        )
    )
    assert len({r.id for r, _ in results}) == 1
    assert sum(created for _, created in results) == 1


async def test_summary_is_compare_and_set(db: Database, seeded: Seeded, clock: FixedClock) -> None:
    store = PgConversationStore(db, clock=clock)
    cid = await open_conversation(store, seeded)
    await store.append(cid, [utterance(derive_event_id("s", i), str(i), clock) for i in range(4)])

    assert await store.set_summary(cid, "first", through_seq=3, expected_previous_through_seq=0)
    # A second writer that read the old state loses.
    assert not await store.set_summary(cid, "stale", through_seq=4, expected_previous_through_seq=0)
    assert await store.set_summary(cid, "second", through_seq=5, expected_previous_through_seq=3)
    record = await store.get(cid)
    assert (record.summary, record.summary_through_seq) == ("second", 5)

    with pytest.raises(InvalidInput):
        await store.set_summary(cid, "future", through_seq=99, expected_previous_through_seq=5)
    with pytest.raises(InvalidInput):
        await store.set_summary(cid, "backwards", through_seq=2, expected_previous_through_seq=5)
