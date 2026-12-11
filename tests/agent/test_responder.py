"""AgentTextResponder against a real PostgreSQL outbox and an in-memory conversation log."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

import pytest

from relay.agent.responder import AgentTextResponder, ResponderConfig, holding_reply
from relay.agent.tools import AgentToolExecutor, ToolDependencies
from relay.conversations.events import (
    AssistantUtterance,
    HandoffRequested,
    MessageQueued,
    MessageReceived,
    StoredEvent,
    ToolCalled,
    ToolCompleted,
)
from relay.conversations.protocols import ConversationContext, ResolutionStatus
from relay.dialogue.types import (
    DialogueRequest,
    Message,
    ResponseComplete,
    StopReason,
    TextDelta,
    ToolCall,
    ToolEffect,
    ToolResult,
    ToolResultPart,
    ToolSpec,
    ToolUsePart,
    Usage,
)
from relay.domain.enums import Channel
from relay.domain.errors import ProviderError
from relay.domain.refs import Actor
from relay.policy.store import PolicyVersion
from relay.storage.db import Database
from tests.agent.fakes import (
    FakeConversationStore,
    FakeIdentityResolver,
    FakeReadModel,
    FakeTransactionalConversationStore,
    FakeWorkflowGateway,
    FixedClock,
    context_for,
    example_policy,
    facts_for,
    occupancy,
    party,
    policy_version,
    resolved,
    slot_prompt,
)
from tests.testkit.realtime import (
    RecordingToolExecutor,
    ScriptedDialogueModel,
    ScriptedResponse,
    ScriptedTool,
    text_response,
    tool_response,
)

pytestmark = pytest.mark.postgres

PORTFOLIO = uuid.UUID("018f0000-0000-7000-8000-000000000001")
PHONE = "+15555550142"
EMAIL = "resident@example.com"
NOW = datetime(2027, 1, 15, 15, 0, tzinfo=UTC)
TENANT = party(PORTFOLIO, "Avery Example", occupancy("4B"))

STATUS_SPEC = ToolSpec(
    name="lookup_open_requests",
    description="List open requests.",
    input_schema={"type": "object", "properties": {}},
    effect=ToolEffect.READ_ONLY,
    timeout_s=1.0,
)


def fast_text(text: str) -> ScriptedResponse:
    return text_response(text, first_token_s=0.0, per_token_s=0.0)


def fast_tool(preamble: str, call: ToolCall) -> ScriptedResponse:
    return tool_response(preamble, call, first_token_s=0.0, per_token_s=0.0)


def lookup_tool(
    result: Callable[[ToolCall], ToolResult] | None = None, duration_s: float = 0.0
) -> RecordingToolExecutor:
    return RecordingToolExecutor(
        [
            ScriptedTool(
                STATUS_SPEC,
                duration_s,
                result or (lambda c: ToolResult(c.call_id, "The resident has no open requests.")),
            )
        ]
    )


@pytest.fixture
async def db(pg_url: str) -> AsyncIterator[Database]:
    database = await Database.connect(pg_url)
    async with database.transaction() as conn:
        await conn.execute(
            "INSERT INTO portfolios (id, slug, display_name) "
            "VALUES ($1, 'example-portfolio', 'Example')",
            PORTFOLIO,
        )
    try:
        yield database
    finally:
        await database.close()


class Thread:
    """One conversation: the record in the fake store, its row in PostgreSQL, a trigger."""

    def __init__(
        self, store: FakeConversationStore, address: str, channel: Channel, body: str
    ) -> None:
        self.store = store
        self.channel = channel
        self.record = store.open(PORTFOLIO, address, party_id=TENANT.id)
        self.address = address
        self.trigger = StoredEvent(
            event_id=uuid.uuid4(),
            channel=channel,
            actor=Actor.system("inbox"),
            occurred_at=NOW,
            payload=MessageReceived(
                inbound_message_id=uuid.uuid4(),
                provider="test",
                provider_message_id="<abc123@mail.example.com>"
                if channel is Channel.EMAIL
                else "SM1",
                from_address=address,
                subject="Leaking faucet" if channel is Channel.EMAIL else None,
                body=body,
            ),
            conversation_id=self.record.id,
            seq=1,
            recorded_at=NOW,
        )
        self.context: ConversationContext = context_for(
            self.record,
            channel,
            facts_for(TENANT, ResolutionStatus.RESOLVED),
            [Message.user_text(body)],
        )

    async def insert(self, db: Database) -> None:
        async with db.transaction() as conn:
            await conn.execute(
                "INSERT INTO conversations (id, portfolio_id, origin_address) VALUES ($1, $2, $3)",
                self.record.id,
                PORTFOLIO,
                self.address,
            )

    def kinds(self) -> list[str]:
        return [e.kind for e in self.store.events[self.record.id]]

    def payloads[P](self, kind: type[P]) -> list[P]:
        return [e.payload for e in self.store.events[self.record.id] if isinstance(e.payload, kind)]


async def _policy(portfolio_id: uuid.UUID) -> PolicyVersion:
    return policy_version(portfolio_id)


def responder(
    model: Any,
    tools: Any,
    store: FakeConversationStore,
    db: Database,
    config: ResponderConfig | None = None,
) -> AgentTextResponder:
    return AgentTextResponder(
        model=model,
        tools=tools,
        store=store,
        database=db,
        policy=_policy,
        clock=FixedClock(NOW),
        config=config,
    )


async def outbox_rows(db: Database) -> list[Any]:
    async with db.acquire() as conn:
        return list(
            await conn.fetch(
                "SELECT id, channel, recipient, payload, urgent, idempotency_key, conversation_id "
                "FROM outbox ORDER BY created_at"
            )
        )


def _staff_recipient() -> str:
    policy = example_policy()
    contact = policy.contacts[policy.sla.escalation_chain[0].contact]
    recipient = contact.sms or contact.email
    assert recipient is not None
    return recipient


# --- tests ---------------------------------------------------------------------------------------


async def test_sms_reply_is_enqueued_once_and_recorded(db: Database) -> None:
    store = FakeConversationStore()
    thread = Thread(store, PHONE, Channel.SMS, "Is anyone fixing my faucet?")
    await thread.insert(db)
    model = ScriptedDialogueModel([fast_text("Yes, it is scheduled.")])
    agent = responder(model, lookup_tool(), store, db)

    await agent.respond(context=thread.context, trigger=thread.trigger)
    await agent.respond(context=thread.context, trigger=thread.trigger)  # inbox redelivery

    rows = await outbox_rows(db)
    assert len(rows) == 1
    row = rows[0]
    assert (row["channel"], row["recipient"], row["urgent"]) == ("sms", PHONE, True)
    assert row["payload"]["body"] == "Yes, it is scheduled."
    assert row["conversation_id"] == thread.record.id
    assert len(model.streams) == 1  # the redelivery reused the committed reply
    assert thread.kinds() == ["assistant.utterance", "message.queued"]
    (utterance,) = thread.payloads(AssistantUtterance)
    assert utterance.generated_text == utterance.heard_text == "Yes, it is scheduled."
    (queued,) = thread.payloads(MessageQueued)
    assert queued.outbox_id == row["id"]
    assert queued.purpose == "dialogue_reply"
    request = model.requests[0]
    assert "replying by text message" in request.system
    assert [s.name for s in request.tools] == ["lookup_open_requests"]


async def test_tool_loop_records_calls_and_feeds_results_back(db: Database) -> None:
    store = FakeConversationStore()
    thread = Thread(store, PHONE, Channel.SMS, "Any open requests?")
    await thread.insert(db)
    call = ToolCall("toolu_1", "lookup_open_requests", {})
    model = ScriptedDialogueModel(
        [fast_tool("Checking.", call), fast_text("You have no open requests.")]
    )
    tools = lookup_tool()
    await responder(model, tools, store, db).respond(context=thread.context, trigger=thread.trigger)

    assert thread.kinds() == [
        "tool.called",
        "tool.completed",
        "assistant.utterance",
        "message.queued",
    ]
    (called,) = thread.payloads(ToolCalled)
    assert called.call_id == "toolu_1"
    assert called.effect == "read_only"
    (completed,) = thread.payloads(ToolCompleted)
    assert completed.content == "The resident has no open requests."
    assert not completed.is_error
    # Tool idempotency keys are derived from the conversation and canonical arguments.
    assert tools.executions[0].ctx.idempotency_key == called.idempotency_key
    assert tools.executions[0].ctx.party_id == str(TENANT.id)

    second = model.requests[1].messages
    assert second[-2] == Message(
        "assistant",
        (
            *(p for p in second[-2].parts if not isinstance(p, ToolUsePart)),
            ToolUsePart("toolu_1", "lookup_open_requests", {}),
        ),
    )
    assert second[-1] == Message(
        "user", (ToolResultPart("toolu_1", "The resident has no open requests."),)
    )
    rows = await outbox_rows(db)
    assert rows[0]["payload"]["body"] == "You have no open requests."


async def test_model_unavailable_sends_holding_reply_and_hands_off(db: Database) -> None:
    store = FakeConversationStore()
    thread = Thread(store, PHONE, Channel.SMS, "My heater is broken")
    await thread.insert(db)

    class DownModel:
        name = "down"

        def stream(self, request: DialogueRequest) -> Any:
            raise ProviderError("anthropic", "overloaded", status=529, retryable=True)

    await responder(DownModel(), lookup_tool(), store, db).respond(
        context=thread.context, trigger=thread.trigger
    )
    rows = await outbox_rows(db)
    expected = holding_reply(example_policy())
    assert "Example Property Management" in expected
    notice, reply = rows
    assert reply["payload"]["body"] == expected
    assert thread.kinds() == ["handoff.requested", "assistant.utterance", "message.queued"]
    (handoff,) = thread.payloads(HandoffRequested)
    assert handoff.reason.startswith("dialogue_unavailable:")
    assert thread.payloads(MessageQueued)[0].purpose == "holding_reply"
    # The promise in the holding reply reaches a person: the policy's first escalation
    # contact, told who wrote and how to reach them, not what they wrote.
    assert notice["recipient"] == _staff_recipient()
    assert notice["conversation_id"] == thread.context.conversation_id
    text = notice["payload"].get("body") or notice["payload"].get("text")
    assert PHONE in text
    assert "My heater is broken" not in text


async def test_handoff_notices_are_bounded_per_conversation(db: Database) -> None:
    """A sender who keeps writing during a model outage gets a holding reply each time, but
    staff are notified once per cooldown; every handoff is still recorded."""
    store = FakeConversationStore()
    first = Thread(store, PHONE, Channel.SMS, "My heater is broken")
    await first.insert(db)

    class DownModel:
        name = "down"

        def stream(self, request: DialogueRequest) -> Any:
            raise ProviderError("anthropic", "overloaded", status=529, retryable=True)

    agent = responder(DownModel(), lookup_tool(), store, db)
    await agent.respond(context=first.context, trigger=first.trigger)
    assert isinstance(first.trigger.payload, MessageReceived)
    later = first.trigger.model_copy(
        update={
            "event_id": uuid.uuid4(),
            "seq": 2,
            "payload": first.trigger.payload.model_copy(
                update={"inbound_message_id": uuid.uuid4(), "body": "Hello? Still cold."}
            ),
        }
    )
    await agent.respond(context=first.context, trigger=later)
    rows = await outbox_rows(db)
    notices = [r for r in rows if r["idempotency_key"].startswith("agent.callback/")]
    assert len(notices) == 1
    assert [r["payload"]["body"] for r in rows if r["recipient"] == PHONE] == [
        holding_reply(example_policy())
    ] * 2
    assert len(first.payloads(HandoffRequested)) == 2


@pytest.mark.parametrize(
    ("steps", "reason"),
    [
        (((0.0, ResponseComplete(StopReason.REFUSAL, Usage(1, 0))),), "dialogue_refused"),
        (((0.0, ResponseComplete(StopReason.END_TURN, Usage(1, 0))),), "dialogue_empty:end_turn"),
        (
            ((0.0, TextDelta("  ")), (0.0, ResponseComplete(StopReason.MAX_TOKENS, Usage(1, 9)))),
            "dialogue_empty:max_tokens",
        ),
    ],
)
async def test_unusable_model_output_falls_back(
    db: Database, steps: tuple[Any, ...], reason: str
) -> None:
    store = FakeConversationStore()
    thread = Thread(store, PHONE, Channel.SMS, "hello")
    await thread.insert(db)
    model = ScriptedDialogueModel([ScriptedResponse(steps)])
    await responder(model, lookup_tool(), store, db).respond(
        context=thread.context, trigger=thread.trigger
    )
    assert thread.payloads(HandoffRequested)[0].reason == reason
    rows = await outbox_rows(db)
    assert [r["recipient"] for r in rows] == [_staff_recipient(), PHONE]


async def test_tool_rounds_are_bounded(db: Database) -> None:
    store = FakeConversationStore()
    thread = Thread(store, PHONE, Channel.SMS, "status?")
    await thread.insert(db)
    model = ScriptedDialogueModel(
        lambda req, i: fast_tool("", ToolCall(f"toolu_{i}", "lookup_open_requests", {}))
    )
    await responder(model, lookup_tool(), store, db, ResponderConfig(max_rounds=2)).respond(
        context=thread.context, trigger=thread.trigger
    )
    assert len(model.streams) == 2
    assert thread.payloads(HandoffRequested)[0].reason == "tool_rounds_exhausted"
    assert thread.kinds().count("tool.called") == 2


async def test_tool_failure_is_contained_and_handed_off(db: Database) -> None:
    store = FakeConversationStore()
    thread = Thread(store, PHONE, Channel.SMS, "status?")
    await thread.insert(db)

    def broken(call: ToolCall) -> ToolResult:
        raise ConnectionError("database unreachable: host=10.0.0.5")

    model = ScriptedDialogueModel(
        [
            fast_tool("", ToolCall("toolu_1", "lookup_open_requests", {})),
            fast_text("A team member will follow up with you."),
        ]
    )
    await responder(model, lookup_tool(broken), store, db).respond(
        context=thread.context, trigger=thread.trigger
    )
    (completed,) = thread.payloads(ToolCompleted)
    assert completed.is_error
    assert "10.0.0.5" not in completed.content
    assert thread.payloads(HandoffRequested)[0].reason == "tool_failed:lookup_open_requests"
    notice, reply = await outbox_rows(db)
    assert reply["payload"]["body"] == "A team member will follow up with you."
    assert notice["recipient"] == _staff_recipient()


async def test_tool_timeout_uses_the_spec_deadline(db: Database) -> None:
    store = FakeConversationStore()
    thread = Thread(store, PHONE, Channel.SMS, "status?")
    await thread.insert(db)
    slow = RecordingToolExecutor(
        [
            ScriptedTool(
                ToolSpec(
                    "lookup_open_requests", "x", {"type": "object"}, ToolEffect.READ_ONLY, 0.05
                ),
                5.0,
                lambda c: ToolResult(c.call_id, "late"),
            )
        ]
    )
    model = ScriptedDialogueModel(
        [
            fast_tool("", ToolCall("toolu_1", "lookup_open_requests", {})),
            fast_text("A team member will follow up."),
        ]
    )
    await responder(model, slow, store, db).respond(context=thread.context, trigger=thread.trigger)
    assert slow.executions[0].cancelled
    assert thread.payloads(HandoffRequested)[0].reason == "tool_timeout:lookup_open_requests"


async def test_email_reply_threads_and_uses_subject(db: Database) -> None:
    store = FakeConversationStore()
    thread = Thread(store, EMAIL, Channel.EMAIL, "The faucet in 4B leaks.")
    await thread.insert(db)
    model = ScriptedDialogueModel([fast_text("Thanks. Which room is the faucet in?")])
    await responder(model, lookup_tool(), store, db).respond(
        context=thread.context, trigger=thread.trigger
    )
    row = (await outbox_rows(db))[0]
    assert (row["channel"], row["recipient"]) == ("email", EMAIL)
    assert row["payload"]["subject"] == "Re: Leaking faucet"
    assert row["payload"]["in_reply_to"] == "<abc123@mail.example.com>"
    assert row["payload"]["text"] == "Thanks. Which room is the faucet in?"
    assert thread.payloads(MessageQueued)[0].subject == "Re: Leaking faucet"
    assert "replying by email" in model.requests[0].system


async def test_long_sms_is_trimmed_at_a_sentence(db: Database) -> None:
    store = FakeConversationStore()
    thread = Thread(store, PHONE, Channel.SMS, "hi")
    await thread.insert(db)
    text = "First sentence here. " + "word " * 30 + "end."
    model = ScriptedDialogueModel([fast_text(text)])
    await responder(model, lookup_tool(), store, db, ResponderConfig(sms_max_chars=60)).respond(
        context=thread.context, trigger=thread.trigger
    )
    body = (await outbox_rows(db))[0]["payload"]["body"]
    assert len(body) <= 60
    assert body == "First sentence here." or body.endswith("…")


async def test_concurrent_attempts_send_once_and_record_the_sent_text(db: Database) -> None:
    store = FakeConversationStore()
    thread = Thread(store, PHONE, Channel.SMS, "hello")
    await thread.insert(db)
    model = ScriptedDialogueModel(lambda req, i: fast_text(f"Reply number {i}."))
    a = responder(model, lookup_tool(), store, db)
    b = responder(model, lookup_tool(), store, db)
    await asyncio.gather(
        a.respond(context=thread.context, trigger=thread.trigger),
        b.respond(context=thread.context, trigger=thread.trigger),
    )
    rows = await outbox_rows(db)
    assert len(rows) == 1
    sent = rows[0]["payload"]["body"]
    assert [u.heard_text for u in thread.payloads(AssistantUtterance)] == [sent]
    assert [q.body for q in thread.payloads(MessageQueued)] == [sent]


async def test_crash_after_enqueue_is_recovered_without_calling_the_model(db: Database) -> None:
    store = FakeConversationStore()
    store.fail_appends_of = {"assistant.utterance"}
    thread = Thread(store, PHONE, Channel.SMS, "hello")
    await thread.insert(db)
    model = ScriptedDialogueModel([fast_text("We are on it.")])
    agent = responder(model, lookup_tool(), store, db)
    with pytest.raises(ConnectionError):
        await agent.respond(context=thread.context, trigger=thread.trigger)
    assert len(await outbox_rows(db)) == 1
    assert thread.kinds() == []

    store.fail_appends_of = set()
    await agent.respond(context=thread.context, trigger=thread.trigger)
    assert len(model.streams) == 1
    assert [u.heard_text for u in thread.payloads(AssistantUtterance)] == ["We are on it."]


async def test_transactional_store_appends_inside_the_outbox_transaction(db: Database) -> None:
    store = FakeTransactionalConversationStore()
    thread = Thread(store, PHONE, Channel.SMS, "hello")
    await thread.insert(db)
    model = ScriptedDialogueModel([fast_text("Hello.")])
    await responder(model, lookup_tool(), store, db).respond(
        context=thread.context, trigger=thread.trigger
    )
    assert len(store.transactional_appends) == 1
    assert thread.kinds() == ["assistant.utterance", "message.queued"]


async def test_rejects_triggers_it_does_not_answer(db: Database) -> None:
    store = FakeConversationStore()
    thread = Thread(store, PHONE, Channel.SMS, "hello")
    agent = responder(ScriptedDialogueModel([]), lookup_tool(), store, db)
    not_a_message = thread.trigger.model_copy(update={"payload": HandoffRequested(reason="x")})
    with pytest.raises(ValueError, match=r"message\.received"):
        await agent.respond(context=thread.context, trigger=not_a_message)
    voice = thread.trigger.model_copy(update={"channel": Channel.VOICE})
    with pytest.raises(ValueError, match="SMS or email"):
        await agent.respond(context=thread.context, trigger=voice)


async def test_same_slot_option_after_a_reschedule_reaches_the_workflow(db: Database) -> None:
    """Text path end to end with the real tool executor: the resident answers "1" to a slot
    prompt, an operator reschedules (a new prompt), and the resident answers "1" again in a
    later message of the same conversation. Both choices must reach the workflow as distinct
    signals; an inbox re-delivery of the second message must not produce a third."""
    store = FakeConversationStore()
    thread = Thread(store, PHONE, Channel.SMS, "1")
    await thread.insert(db)
    gateway = FakeWorkflowGateway()
    reads = FakeReadModel()
    request_id = uuid.uuid4()
    reads.prompts.append((TENANT.id, slot_prompt(request_id, "Mon 8-12", "Mon 12-4")))
    tools = AgentToolExecutor(
        ToolDependencies(
            database=db,
            gateway=gateway,
            identity=FakeIdentityResolver({PHONE: resolved(TENANT)}),
            conversations=store,
            policy=_policy,
            requests=reads,
            prompts=reads,
            clock=FixedClock(NOW),
        )
    )
    choose = ToolCall("toolu_1", "choose_appointment_slot", {"option_number": 1})

    def turn() -> ScriptedDialogueModel:
        return ScriptedDialogueModel([fast_tool("", choose), fast_text("Booked option 1.")])

    await responder(turn(), tools, store, db).respond(
        context=thread.context, trigger=thread.trigger
    )
    rescheduled = replace(slot_prompt(request_id, "Wed 8-12", "Wed 12-4"), prompt_id=uuid.uuid4())
    reads.prompts = [(TENANT.id, rescheduled)]
    later = thread.trigger.model_copy(update={"event_id": uuid.uuid4(), "seq": 9})
    await responder(turn(), tools, store, db).respond(context=thread.context, trigger=later)
    await responder(turn(), tools, store, db).respond(context=thread.context, trigger=later)

    assert [r for r, _ in gateway.selections] == [str(request_id)] * 2
    first, second = (s for _, s in gateway.selections)
    assert first.prompt_id != second.prompt_id
    assert first.selection_id != second.selection_id
    assert len(await outbox_rows(db)) == 2
