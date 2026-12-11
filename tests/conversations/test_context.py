"""Context assembly: history validity over arbitrary event logs (property-based), heard-text
only, trimming, and the assembled context against PostgreSQL."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from relay.conversations.context import PgContextAssembler, events_to_messages, fit_history
from relay.conversations.events import (
    AssistantUtterance,
    EventPayload,
    IdentityResolved,
    MessageQueued,
    MessageReceived,
    NewEvent,
    SafetyDetected,
    StoredEvent,
    ToolCalled,
    ToolCompleted,
    UserUtterance,
)
from relay.conversations.store import PgConversationStore, derive_event_id
from relay.dialogue.types import TextPart, ToolResultPart, ToolUsePart, validate_history
from relay.domain.enums import ActorKind, Channel, IssueCategory, Severity
from relay.domain.refs import Actor
from relay.storage.db import Database
from tests.conversations.support import (
    FixedClock,
    RecordingSummarizer,
    Seeded,
    seed_prompt,
    seed_request,
    seed_tenant,
)

_T = datetime(2026, 12, 1, tzinfo=UTC)
_CONV = uuid.UUID(int=1)
_OUTBOX = uuid.UUID(int=2)


def _stored(seq: int, payload: EventPayload) -> StoredEvent:
    return StoredEvent.model_validate(
        {
            "event_id": uuid.UUID(int=1000 + seq),
            "channel": Channel.VOICE,
            "actor": Actor(ActorKind.SYSTEM, "test"),
            "occurred_at": _T,
            "payload": payload,
            "conversation_id": _CONV,
            "seq": seq,
            "recorded_at": _T,
        }
    )


words = st.text(alphabet="abcdefgh ", min_size=0, max_size=30)
call_ids = st.sampled_from(["c1", "c2", "c3", "c4"])


@st.composite
def payloads(draw: st.DrawFn) -> EventPayload:
    kind = draw(st.integers(0, 7))
    if kind == 0:
        return UserUtterance(turn_id="t", text=draw(words), endpoint_reason="provider")
    if kind == 1:
        return MessageReceived(
            inbound_message_id=_CONV,
            provider="p",
            provider_message_id="m",
            from_address="+15555550100",
            body=draw(words),
        )
    if kind == 2:
        heard = draw(words)
        # Generated text carries a marker that must never reach history.
        return AssistantUtterance(
            turn_id="t",
            generated_text=f"{heard} GENERATED-ONLY",
            heard_text=heard,
            interrupted=draw(st.booleans()),
        )
    if kind == 3:
        return ToolCalled(
            turn_id="t",
            call_id=draw(call_ids),
            name="lookup",
            arguments={"q": draw(words)},
            effect="read_only",
            idempotency_key="k",
        )
    if kind == 4:
        return ToolCompleted(
            turn_id="t",
            call_id=draw(call_ids),
            name="lookup",
            content=draw(words),
            is_error=False,
            cancelled=draw(st.booleans()),
        )
    if kind == 5:
        return MessageQueued(
            outbox_id=_OUTBOX,
            channel=Channel.SMS,
            recipient="+15555550100",
            body=draw(words),
            purpose=draw(st.sampled_from(["dialogue_reply", "scheduling_offer"])),
        )
    if kind == 6:
        return SafetyDetected(
            turn_id=None,
            severity=Severity.EMERGENCY,
            category=IssueCategory.GAS,
            rule_ids=["gas"],
            guidance_key="gas",
            guidance_delivered=True,
        )
    return IdentityResolved(status="unknown", party_id=None, method="phone:pms")


@settings(max_examples=400, deadline=None)
@given(
    st.lists(payloads(), max_size=40),
    st.integers(min_value=1, max_value=200),
    st.booleans(),
)
def test_history_is_always_valid_and_uses_heard_text(
    events: list[EventPayload], budget: int, for_reply: bool
) -> None:
    stored = [_stored(i + 1, p) for i, p in enumerate(events)]
    history = fit_history(events_to_messages(stored), max_tokens=budget, for_reply=for_reply)

    validate_history(history)
    if for_reply and history:
        assert history[-1].role == "user"
    heard = {p.heard_text for p in events if isinstance(p, AssistantUtterance)}
    notices = {
        p.body for p in events if isinstance(p, MessageQueued) and p.purpose != "dialogue_reply"
    }
    for message in history:
        for part in message.parts:
            if isinstance(part, TextPart):
                assert "GENERATED-ONLY" not in part.text
                if message.role == "assistant":
                    assert part.text in heard | notices
    # Every tool_use in history is paired with a non-cancelled completion.
    completed = {p.call_id for p in events if isinstance(p, ToolCompleted) and not p.cancelled}
    for message in history:
        for part in message.parts:
            if isinstance(part, ToolUsePart | ToolResultPart):
                assert part.call_id in completed


def test_tool_pair_survives_barge_in_ordering() -> None:
    """Side-effecting call announced in an interrupted sentence; the caller spoke before
    the result arrived. The pair stays intact and the result opens the next user turn."""
    events: list[EventPayload] = [
        UserUtterance(turn_id="1", text="my sink is leaking", endpoint_reason="provider"),
        ToolCalled(
            turn_id="2", call_id="c1", name="report_issue", arguments={},
            effect="side_effecting", idempotency_key="k",
        ),
        AssistantUtterance(
            turn_id="2", generated_text="I'm opening a request for you now and",
            heard_text="I'm opening a request", interrupted=True,
        ),
        UserUtterance(turn_id="3", text="also the light", endpoint_reason="silence_max"),
        ToolCompleted(turn_id="2", call_id="c1", name="report_issue", content="R-1",
                      is_error=False),
    ]  # fmt: skip
    history = fit_history(
        events_to_messages([_stored(i + 1, p) for i, p in enumerate(events)]),
        max_tokens=1000,
        for_reply=True,
    )
    assert [m.role for m in history] == ["user", "assistant", "user", "assistant", "user"]
    assert isinstance(history[1].parts[0], ToolUsePart)
    assert isinstance(history[2].parts[0], ToolResultPart)
    assert history[3].text == "I'm opening a request"
    # The trailing assistant would be removed for a reply only if nothing followed it.
    assert history[4].text == "also the light"


def _event(n: int, payload: EventPayload, clock: FixedClock) -> NewEvent:
    return NewEvent(
        event_id=derive_event_id("ctx", n),
        channel=Channel.SMS,
        actor=Actor(ActorKind.TENANT, "t"),
        occurred_at=clock.now(),
        payload=payload,
    )


@pytest.mark.postgres
async def test_assemble_reads_summary_requests_prompts_and_bounds_history(
    db: Database, seeded: Seeded, clock: FixedClock
) -> None:
    store = PgConversationStore(db, clock=clock)
    party = await seed_tenant(db, seeded.portfolio_id, name="Ana Ruiz", phone="+15555550111")
    record, _ = await store.open_or_continue(
        portfolio_id=seeded.portfolio_id,
        party_id=party,
        origin_address="+15555550111",
        channel=Channel.SMS,
        continuity_window=timedelta(days=7),
        reason="test",
    )
    async with db.acquire() as conn:
        unit_ref = await conn.fetchval(
            "SELECT unit_ref FROM occupancies WHERE party_id = $1", party
        )
    request_id = await seed_request(db, seeded.portfolio_id, unit_ref=unit_ref)
    await seed_request(db, seeded.portfolio_id, unit_ref=unit_ref, stage="closed", title="Old")
    prompt_id, _ = await seed_prompt(
        db, seeded.portfolio_id, party, kind="slot_selection", options=3, request_id=request_id
    )
    received = MessageReceived(
        inbound_message_id=uuid.uuid4(),
        provider="twilio",
        provider_message_id="SM1",
        from_address="+15555550111",
        body="when is the plumber coming?",
    )
    stored = await store.append(
        record.id,
        [
            _event(1, received, clock),
            _event(
                2,
                AssistantUtterance(
                    turn_id="r", generated_text="Soon.", heard_text="Soon.", interrupted=False
                ),
                clock,
            ),
        ],
    )
    await store.set_summary(record.id, "Earlier: reported a dishwasher.", through_seq=1,
                            expected_previous_through_seq=0)  # fmt: skip

    assembler = PgContextAssembler(db, store, RecordingSummarizer(), clock=clock)
    ctx = await assembler.assemble(
        record.id, channel=Channel.SMS, max_history_tokens=500, through_seq=stored[0].seq
    )
    assert ctx.summary == "Earlier: reported a dishwasher."
    assert [m.text for m in ctx.history] == ["when is the plumber coming?"]
    assert ctx.through_seq == stored[0].seq
    assert ctx.facts.display_name == "Ana Ruiz"
    assert ctx.facts.unit_label == "Unit 4B"
    assert [r.request_id for r in ctx.open_requests] == [request_id]
    assert [p.prompt_id for p in ctx.open_prompts] == [prompt_id]
    assert len(ctx.open_prompts[0].options) == 3


@pytest.mark.postgres
async def test_concurrent_summary_refresh_advances_exactly_once(
    db: Database, seeded: Seeded, clock: FixedClock
) -> None:
    store = PgConversationStore(db, clock=clock)
    record, _ = await store.open_or_continue(
        portfolio_id=seeded.portfolio_id,
        party_id=None,
        origin_address="+15555550112",
        channel=Channel.VOICE,
        continuity_window=timedelta(days=7),
        reason="test",
    )
    events = []
    for i in range(30):
        payload: EventPayload
        if i % 2 == 0:
            payload = UserUtterance(turn_id=str(i), text=f"user {i}", endpoint_reason="provider")
        else:
            payload = AssistantUtterance(
                turn_id=str(i), generated_text=f"a {i}", heard_text=f"a {i}", interrupted=False
            )
        events.append(_event(i, payload, clock))
    await store.append(record.id, events)
    summarize = RecordingSummarizer()
    assembler = PgContextAssembler(db, store, summarize, clock=clock)

    results = await asyncio.gather(*(assembler.refresh_summary(record.id) for _ in range(4)))
    assert sum(results) == 1
    after = await store.get(record.id)
    assert after.summary_through_seq > 0
    # The cut lands on the start of a user turn: the next event is user speech.
    remaining = await store.read(record.id, after_seq=after.summary_through_seq, limit=1)
    assert isinstance(remaining[0].payload, UserUtterance)
    ctx = await assembler.assemble(record.id, channel=Channel.VOICE, max_history_tokens=10_000)
    assert ctx.summary == after.summary
    assert ctx.history[0].text == remaining[0].payload.text
