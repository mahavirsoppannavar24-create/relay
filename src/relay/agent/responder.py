"""Dialogue replies to inbound text messages (SMS, email).

One ``respond`` call handles one inbound message (the trigger event): it runs the text model
with the agent's tools for up to ``max_rounds`` rounds, records every tool call and result in
the conversation log, and enqueues exactly one reply through the outbox.

Exactly-once reply. The outbox row keyed ``derive_key("reply", trigger.event_id)`` is the
commit point of a turn:

* Before generating, the responder looks for that row. If it exists (an earlier attempt
  committed and then crashed, or the inbox re-delivered the message), the stored reply text is
  recorded in the conversation log and the model is not called again -- so the log always
  states what was actually sent.
* If two attempts race, ``outbox.enqueue`` lets one insert win; the loser reads the winner's
  text back inside the same transaction and records that text.
* Conversation events use ids derived from the trigger event id (and the round and call id
  for tool events), so re-appending them is a no-op.

When the conversation store can append inside the caller's transaction (it implements
``TransactionalEventAppend``), the reply's ``assistant.utterance`` and ``message.queued``
events commit atomically with the outbox row; otherwise they are appended right after, and
the recovery path above closes the gap after a crash.

Side effects of tools are idempotent on their own keys (see ``relay.agent.tools``), so a
re-run that calls the same tool with the same arguments does not act twice.

When the model is unavailable (provider error, refusal, empty or truncated output, tool loop
not converging, or a tool failing for infrastructure reasons), the resident gets a holding
reply worded from policy, the conversation gets a ``handoff.requested`` event, and the
policy's first escalation contact is notified in the same transaction
(``relay.conversations.staff``).
"""

from __future__ import annotations

import asyncio
import logging
import re
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Protocol, runtime_checkable

from relay.agent.prompts import PromptBuilder
from relay.agent.tools import AGENT_ACTOR, PolicyLoader
from relay.conversations.events import (
    AssistantUtterance,
    HandoffRequested,
    MessageQueued,
    MessageReceived,
    NewEvent,
    StoredEvent,
    ToolCalled,
    ToolCompleted,
)
from relay.conversations.protocols import ConversationContext, ConversationStore
from relay.conversations.staff import STAFF_NOTICE_COOLDOWN, describe_sender, notify_staff
from relay.dialogue.protocols import DialogueModel, ToolExecutor
from relay.dialogue.types import (
    DialoguePurpose,
    DialogueRequest,
    Message,
    Part,
    ResponseComplete,
    StopReason,
    TextDelta,
    TextPart,
    ToolCall,
    ToolCallRequested,
    ToolContext,
    ToolEffect,
    ToolResult,
    ToolResultPart,
    ToolSpec,
    ToolUsePart,
)
from relay.domain.clock import Clock, SystemClock
from relay.domain.enums import Channel, OutboxChannel
from relay.domain.errors import CapabilityUnavailable, ProviderError
from relay.domain.ids import derive_key
from relay.integrations.delivery.protocol import EmailPayload, NewOutboxMessage, SmsPayload
from relay.observability import instruments, names
from relay.policy.model import Policy
from relay.storage.db import Connection, Database
from relay.storage.outbox import enqueue

log = logging.getLogger(__name__)

SMS_MAX_CHARS = 1600
_MESSAGE_ID = re.compile(r"^<[^<>@\s]+@[^<>\s]+>$")
_BLANK_LINES = re.compile(r"\n{3,}")
_SENTENCE_END = re.compile(r"[.!?](?=\s|$)")


@runtime_checkable
class TransactionalEventAppend(Protocol):
    """Optional capability of a ``ConversationStore``: append inside a caller-owned
    transaction, with the same idempotency semantics as ``append``
    (``relay.conversations.store.PgConversationStore.append_in``)."""

    async def append_in(
        self, conn: Connection, conversation_id: uuid.UUID, events: Sequence[NewEvent]
    ) -> list[StoredEvent]: ...


@dataclass(frozen=True, slots=True)
class ResponderConfig:
    max_rounds: int = 5
    """Model calls per inbound message, including the final answer."""
    max_tokens: int = 2048
    """Per model call; includes any reasoning the model does before answering."""
    sms_max_chars: int = SMS_MAX_CHARS
    email_max_chars: int = 8000
    staff_notice_cooldown: timedelta = STAFF_NOTICE_COOLDOWN
    """Minimum spacing of staff notices for one conversation (shared with callbacks)."""


@dataclass(frozen=True, slots=True)
class _Outcome:
    text: str | None
    handoff_reason: str | None


def holding_reply(policy: Policy) -> str:
    """Reply sent when the dialogue model cannot produce one; staff are handed the thread."""
    org = policy.conversation.organization_name
    return f"Thanks for your message. A member of the {org} team will follow up with you."


def _trim(text: str, limit: int) -> str:
    text = _BLANK_LINES.sub("\n\n", text.strip())
    if len(text) <= limit:
        return text
    head = text[:limit]
    ends = [m.end() for m in _SENTENCE_END.finditer(head)]
    if ends and ends[-1] > limit // 2:
        return head[: ends[-1]].rstrip()
    cut = head.rsplit(" ", 1)[0] if " " in head else head
    return cut.rstrip()[: limit - 1] + "…"


class AgentTextResponder:
    """``relay.conversations.protocols.TextResponder`` driven by a ``DialogueModel``."""

    def __init__(
        self,
        *,
        model: DialogueModel,
        tools: ToolExecutor,
        store: ConversationStore,
        database: Database,
        policy: PolicyLoader,
        prompts: PromptBuilder | None = None,
        clock: Clock | None = None,
        config: ResponderConfig | None = None,
    ) -> None:
        self._model = model
        self._tools = tools
        self._store = store
        self._db = database
        self._policy = policy
        self._prompts = prompts or PromptBuilder()
        self._clock = clock or SystemClock()
        self._config = config or ResponderConfig()
        if self._config.max_rounds < 1:
            raise ValueError("max_rounds must be >= 1")

    async def respond(self, *, context: ConversationContext, trigger: StoredEvent) -> None:
        payload = trigger.payload
        if not isinstance(payload, MessageReceived):
            raise ValueError(f"text replies answer message.received events, not {trigger.kind}")
        if trigger.channel not in (Channel.SMS, Channel.EMAIL):
            raise ValueError(f"text replies are sent by SMS or email, not {trigger.channel}")
        turn = _Turn(trigger, context)
        attrs = {
            names.ATTR_CONVERSATION_ID: str(context.conversation_id),
            names.ATTR_CHANNEL: trigger.channel.value,
            names.ATTR_TURN_ID: turn.turn_id,
        }
        with instruments.tracer().start_as_current_span(names.SPAN_TEXT_TURN, attributes=attrs):
            existing = await self._existing_reply(turn.reply_key)
            if existing is not None:
                outbox_id, body = existing
                log.info("reply already committed; recording it", extra=_ids(turn))
                await self._store.append(
                    context.conversation_id,
                    turn.reply_events(body, outbox_id, payload, self._clock),
                )
                return
            active = await self._policy(context.portfolio_id)
            outcome = await self._converse(turn, active.policy)
            text = outcome.text
            purpose = "dialogue_reply"
            if text is None:
                text, purpose = holding_reply(active.policy), "holding_reply"
            if outcome.handoff_reason is not None:
                # Recorded before the reply commits so that a crash in between cannot lose it.
                await self._handoff(turn, payload, active.policy, outcome.handoff_reason)
            limit = (
                self._config.email_max_chars
                if trigger.channel is Channel.EMAIL
                else self._config.sms_max_chars
            )
            await self._commit(turn, payload, _trim(text, limit), purpose)
            log.info(
                "text reply queued",
                extra={**_ids(turn), "purpose": purpose, "handoff": outcome.handoff_reason},
            )

    # --- dialogue loop ------------------------------------------------------------------------

    async def _converse(self, turn: _Turn, policy: Policy) -> _Outcome:
        context = turn.context
        system = self._prompts.build(policy=policy, context=context)
        specs = self._tools.specs(turn.channel)
        by_name = {s.name: s for s in specs}
        history: list[Message] = list(context.history)
        handoff: str | None = None
        for round_no in range(self._config.max_rounds):
            request = DialogueRequest(
                purpose=DialoguePurpose.TEXT,
                system=system,
                messages=tuple(history),
                tools=specs,
                max_tokens=self._config.max_tokens,
                metadata={"conversation_id": str(context.conversation_id), "turn_id": turn.turn_id},
            )
            try:
                text, calls, stop = await self._generate(request)
            except (ProviderError, CapabilityUnavailable) as exc:
                log.warning(
                    "dialogue model unavailable", extra={**_ids(turn), "error_code": exc.code}
                )
                return _Outcome(None, f"dialogue_unavailable:{exc.code}")
            if stop is StopReason.REFUSAL:
                return _Outcome(None, "dialogue_refused")
            if not calls:
                if not text.strip():
                    return _Outcome(None, f"dialogue_empty:{stop.value}")
                return _Outcome(text, handoff)
            parts: list[Part] = [TextPart(text)] if text.strip() else []
            parts.extend(ToolUsePart(c.call_id, c.name, c.arguments) for c in calls)
            history.append(Message("assistant", tuple(parts)))
            results: list[Part] = []
            for call in calls:
                result, failed = await self._run_tool(turn, round_no, call, by_name.get(call.name))
                handoff = handoff or failed
                results.append(ToolResultPart(call.call_id, result.content, result.is_error))
            history.append(Message("user", tuple(results)))
        return _Outcome(None, "tool_rounds_exhausted")

    async def _generate(self, request: DialogueRequest) -> tuple[str, list[ToolCall], StopReason]:
        text: list[str] = []
        calls: list[ToolCall] = []
        stop: StopReason | None = None
        async with self._model.stream(request) as events:
            async for event in events:
                if isinstance(event, TextDelta):
                    text.append(event.text)
                elif isinstance(event, ToolCallRequested):
                    calls.append(event.call)
                elif isinstance(event, ResponseComplete):
                    stop = event.stop_reason
        if stop is None:
            raise ProviderError(self._model.name, "stream ended without completion", retryable=True)
        return "".join(text), calls, stop

    async def _run_tool(
        self, turn: _Turn, round_no: int, call: ToolCall, spec: ToolSpec | None
    ) -> tuple[ToolResult, str | None]:
        conversation_id = turn.context.conversation_id
        effect = spec.effect if spec is not None else ToolEffect.READ_ONLY
        timeout_s = spec.timeout_s if spec is not None else 5.0
        key = derive_key(f"tool.{call.name}", str(conversation_id), dict(call.arguments))
        await self._store.append(
            conversation_id,
            [
                turn.event(
                    ("tool_called", round_no, call.call_id),
                    ToolCalled(
                        turn_id=turn.turn_id,
                        call_id=call.call_id,
                        name=call.name,
                        arguments=dict(call.arguments),
                        effect=effect.value,
                        idempotency_key=key,
                    ),
                    self._clock,
                )
            ],
        )
        ctx = ToolContext(
            portfolio_id=str(turn.context.portfolio_id),
            conversation_id=str(conversation_id),
            channel=turn.channel,
            turn_id=turn.turn_id,
            party_id=str(turn.context.facts.party_id) if turn.context.facts.party_id else None,
            idempotency_key=key,
            deadline=self._clock.now() + timedelta(seconds=timeout_s),
        )
        failed: str | None = None
        try:
            async with asyncio.timeout(timeout_s):
                result = await self._tools.execute(call, ctx)
        except TimeoutError:
            failed = f"tool_timeout:{call.name}"
            result = _infrastructure_failure(call, "did not finish in time")
        except Exception as exc:  # infrastructure failure inside a tool; never fatal to the reply
            failed = f"tool_failed:{call.name}"
            log.warning(
                "agent tool failed",
                extra={**_ids(turn), "tool": call.name, "error": type(exc).__name__},
            )
            result = _infrastructure_failure(call, "is unavailable right now")
        await self._store.append(
            conversation_id,
            [
                turn.event(
                    ("tool_completed", round_no, call.call_id),
                    ToolCompleted(
                        turn_id=turn.turn_id,
                        call_id=call.call_id,
                        name=call.name,
                        content=result.content,
                        is_error=result.is_error,
                        data=dict(result.data) if result.data is not None else None,
                    ),
                    self._clock,
                )
            ],
        )
        return result, failed

    async def _handoff(
        self, turn: _Turn, inbound: MessageReceived, policy: Policy, reason: str
    ) -> None:
        """Record the handoff and notify staff in one transaction: the holding reply (or a
        reply worded after a tool failure) tells the resident a team member will follow up,
        so someone must actually be told (``relay.conversations.staff``)."""
        context = turn.context
        facts = context.facts
        who = describe_sender(facts.display_name, facts.unit_label, facts.property_label)
        summary = (
            f"A resident message needs a reply from staff: the automated assistant could not "
            f"handle it ({reason}). From {who} at {inbound.from_address} via "
            f"{turn.channel.value}. Conversation {context.conversation_id}."
        )
        event = turn.event("handoff", HandoffRequested(reason=reason), self._clock)
        transactional = self._store if isinstance(self._store, TransactionalEventAppend) else None
        async with self._db.transaction() as conn:
            notice = await notify_staff(
                conn,
                policy=policy,
                portfolio_id=context.portfolio_id,
                conversation_id=context.conversation_id,
                summary=summary,
                subject=f"{policy.conversation.organization_name}: resident message needs a reply",
                cooldown=self._config.staff_notice_cooldown,
            )
            if transactional is not None:
                await transactional.append_in(conn, context.conversation_id, [event])
        if transactional is None:
            await self._store.append(context.conversation_id, [event])
        log.warning(
            "dialogue handed off to staff",
            extra={**_ids(turn), "reason": reason, "staff_notified": notice.created},
        )

    # --- commit -------------------------------------------------------------------------------

    async def _existing_reply(self, reply_key: str) -> tuple[uuid.UUID, str] | None:
        async with self._db.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT id, payload FROM outbox WHERE idempotency_key = $1", reply_key
            )
        if row is None:
            return None
        return row["id"], _payload_text(row["payload"])

    async def _commit(self, turn: _Turn, payload: MessageReceived, text: str, purpose: str) -> None:
        message = _reply_message(turn, payload, text)
        transactional = self._store if isinstance(self._store, TransactionalEventAppend) else None
        async with self._db.transaction() as conn:
            result = await enqueue(conn, message)
            if not result.created:
                # A concurrent attempt committed first; record what it is sending.
                stored = await conn.fetchval("SELECT payload FROM outbox WHERE id = $1", result.id)
                text = _payload_text(stored)
            events = turn.reply_events(text, result.id, payload, self._clock, purpose=purpose)
            if transactional is not None:
                await transactional.append_in(conn, turn.context.conversation_id, events)
        if transactional is None:
            await self._store.append(turn.context.conversation_id, events)


class _Turn:
    """Deterministic identifiers for one inbound message's dialogue turn."""

    def __init__(self, trigger: StoredEvent, context: ConversationContext) -> None:
        self.trigger = trigger
        self.context = context
        self.channel = trigger.channel
        self.reply_key = derive_key("reply", trigger.event_id)
        self.turn_id = str(self.event_id("turn"))

    def event_id(self, *parts: object) -> uuid.UUID:
        key = derive_key("agent.text", self.trigger.event_id, *parts)
        return uuid.uuid5(uuid.NAMESPACE_URL, key)

    def event(self, discriminator: object, payload: Any, clock: Clock) -> NewEvent:
        parts = discriminator if isinstance(discriminator, tuple) else (discriminator,)
        return NewEvent(
            event_id=self.event_id(*parts),
            channel=self.channel,
            actor=AGENT_ACTOR,
            occurred_at=clock.now(),
            payload=payload,
            causation_id=self.trigger.event_id,
            correlation_id=self.trigger.correlation_id,
        )

    def reply_events(
        self,
        text: str,
        outbox_id: uuid.UUID,
        inbound: MessageReceived,
        clock: Clock,
        *,
        purpose: str = "dialogue_reply",
    ) -> list[NewEvent]:
        return [
            self.event(
                "assistant",
                AssistantUtterance(
                    turn_id=self.turn_id, generated_text=text, heard_text=text, interrupted=False
                ),
                clock,
            ),
            self.event(
                "queued",
                MessageQueued(
                    outbox_id=outbox_id,
                    channel=self.channel,
                    recipient=inbound.from_address,
                    body=text,
                    subject=_reply_subject(inbound.subject)
                    if self.channel is Channel.EMAIL
                    else None,
                    purpose=purpose,
                ),
                clock,
            ),
        ]


def _ids(turn: _Turn) -> dict[str, str]:
    return {
        "conversation_id": str(turn.context.conversation_id),
        "trigger_event_id": str(turn.trigger.event_id),
        "turn_id": turn.turn_id,
    }


def _infrastructure_failure(call: ToolCall, what: str) -> ToolResult:
    return ToolResult(
        call.call_id,
        f"The {call.name} action {what}. Do not retry it. Tell the resident their message is "
        "noted and a team member will follow up.",
        is_error=True,
        data={"reason": "infrastructure"},
    )


def _reply_subject(subject: str | None) -> str:
    if not subject:
        return "Re: your maintenance message"
    return subject if subject.lower().startswith("re:") else f"Re: {subject}"


def _reply_message(turn: _Turn, inbound: MessageReceived, text: str) -> NewOutboxMessage:
    common: dict[str, Any] = {
        "portfolio_id": turn.context.portfolio_id,
        "idempotency_key": turn.reply_key,
        "conversation_id": turn.context.conversation_id,
        # The resident wrote moments ago and is waiting: quiet hours defer only unsolicited
        # notices, not answers.
        "urgent": True,
    }
    if turn.channel is Channel.EMAIL:
        in_reply_to = (
            inbound.provider_message_id if _MESSAGE_ID.match(inbound.provider_message_id) else None
        )
        return NewOutboxMessage(
            channel=OutboxChannel.EMAIL,
            recipient=inbound.from_address,
            payload=EmailPayload(
                to=inbound.from_address,
                subject=_reply_subject(inbound.subject),
                text=text,
                in_reply_to=in_reply_to,
            ),
            **common,
        )
    return NewOutboxMessage(
        channel=OutboxChannel.SMS,
        recipient=inbound.from_address,
        payload=SmsPayload(to=inbound.from_address, body=text),
        **common,
    )


def _payload_text(payload: Any) -> str:
    if isinstance(payload, dict):
        for key in ("body", "text"):
            value = payload.get(key)
            if isinstance(value, str):
                return value
    raise ValueError("outbox reply row has no message text")
