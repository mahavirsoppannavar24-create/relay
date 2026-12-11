"""Context assembly for the dialogue model: summary + recent events + open work + prompts.

History construction (``events_to_messages``) maps the event log onto the alternating,
tool-paired message model that ``validate_history`` enforces:

* caller speech (``user.utterance``) and inbound texts (``message.received``) are user text;
* ``assistant.utterance`` contributes ``heard_text`` only -- never what was generated but
  not heard (spoken-truth reconciliation, ``relay.realtime.session.marks``);
* outbound notices the party read (``message.queued`` other than dialogue replies, which are
  already recorded as assistant utterances) are assistant text;
* a ``tool.called`` enters history only together with its non-cancelled ``tool.completed``:
  the ``tool_use`` part goes into the assistant message at the call's position and the
  ``tool_result`` opens the next user message. Incomplete pairs (crash, read-only call
  cancelled by barge-in, or the call event folded into the summary) are dropped.

The result is then repaired at the front (history must start with a user message and may not
open with results whose calls were cut off), trimmed from the front to the token budget
(estimate: characters / 4), and, for replies, trimmed at the back so it ends with a user
message. The output always satisfies ``validate_history``.
"""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from relay.conversations.events import (
    AssistantUtterance,
    IdentityResolved,
    MessageQueued,
    MessageReceived,
    StoredEvent,
    ToolCalled,
    ToolCompleted,
    UserUtterance,
)
from relay.conversations.identity import load_parties
from relay.conversations.prompts import OpenPrompt, load_open_prompts
from relay.conversations.protocols import (
    CallerFacts,
    ConversationContext,
    PromptSummary,
    RequestSummary,
    ResolutionStatus,
)
from relay.conversations.store import PgConversationStore
from relay.dialogue.types import (
    Message,
    Part,
    TextPart,
    ToolResultPart,
    ToolUsePart,
    validate_history,
)
from relay.domain.clock import Clock, SystemClock
from relay.domain.enums import Channel, RequestStage, Severity
from relay.storage.db import Database

log = logging.getLogger(__name__)

Summarize = Callable[[str | None, Sequence[Message]], Awaitable[str]]
"""``async def summarize(previous: str | None, messages: Sequence[Message]) -> str``."""

_MESSAGE_OVERHEAD_TOKENS = 4
_REPLY_PURPOSE = "dialogue_reply"
_MAX_OPEN_REQUESTS = 10


# --- pure history construction ----------------------------------------------------------


class _Builder:
    def __init__(self) -> None:
        self.messages: list[tuple[str, list[Part]]] = []
        self.pending: list[ToolResultPart] = []

    def _last(self, role: str) -> list[Part] | None:
        if self.messages and self.messages[-1][0] == role:
            return self.messages[-1][1]
        return None

    def _flush_results(self) -> None:
        if self.pending:
            self.messages.append(("user", list(self.pending)))
            self.pending = []

    def user_text(self, text: str) -> None:
        if self.pending:
            self.messages.append(("user", [*self.pending, TextPart(text)]))
            self.pending = []
            return
        last = self._last("user")
        if last is not None:
            last.append(TextPart(text))
        else:
            self.messages.append(("user", [TextPart(text)]))

    def assistant_text(self, text: str) -> None:
        self._flush_results()
        last = self._last("assistant")
        if last is not None:
            last.append(TextPart(text))
        else:
            self.messages.append(("assistant", [TextPart(text)]))

    def tool_pair(self, use: ToolUsePart, result: ToolResultPart) -> None:
        # Pending results imply the last message is the assistant message holding their
        # calls, so consecutive pairs become parallel calls answered together.
        last = self._last("assistant")
        if last is None:
            self.messages.append(("assistant", [use]))
        else:
            last.append(use)
        self.pending.append(result)

    def build(self) -> list[Message]:
        self._flush_results()
        out: list[Message] = []
        for role, parts in self.messages:
            out.append(Message("user" if role == "user" else "assistant", tuple(parts)))
        return out


def events_to_messages(events: Sequence[StoredEvent]) -> list[Message]:
    completed: dict[str, ToolCompleted] = {}
    for event in events:
        p = event.payload
        if isinstance(p, ToolCompleted) and not p.cancelled and p.call_id not in completed:
            completed[p.call_id] = p
    used: set[str] = set()
    b = _Builder()
    for event in events:
        p = event.payload
        if isinstance(p, UserUtterance):
            if p.text.strip():
                b.user_text(p.text)
        elif isinstance(p, MessageReceived):
            body = p.body.strip()
            text = f"Subject: {p.subject}\n\n{body}" if p.subject else body
            if text:
                b.user_text(text)
        elif isinstance(p, AssistantUtterance):
            if p.heard_text.strip():
                b.assistant_text(p.heard_text)
        elif isinstance(p, MessageQueued):
            if p.purpose != _REPLY_PURPOSE and p.body.strip():
                b.assistant_text(p.body)
        elif isinstance(p, ToolCalled):
            result = completed.get(p.call_id)
            if result is None or p.call_id in used:
                continue
            used.add(p.call_id)
            b.tool_pair(
                ToolUsePart(p.call_id, p.name, dict(p.arguments)),
                ToolResultPart(p.call_id, result.content, result.is_error),
            )
    return b.build()


def estimate_tokens(message: Message) -> int:
    chars = 0
    for part in message.parts:
        if isinstance(part, TextPart):
            chars += len(part.text)
        elif isinstance(part, ToolUsePart):
            chars += len(part.name) + len(json.dumps(dict(part.arguments), default=str))
        else:
            chars += len(part.content)
    return chars // 4 + _MESSAGE_OVERHEAD_TOKENS


def _repair_front(messages: list[Message]) -> list[Message]:
    msgs = list(messages)
    while msgs:
        first = msgs[0]
        if first.role == "assistant":
            orphaned = {p.call_id for p in first.parts if isinstance(p, ToolUsePart)}
            msgs.pop(0)
            if orphaned and msgs and msgs[0].role == "user":
                kept = tuple(
                    p
                    for p in msgs[0].parts
                    if not (isinstance(p, ToolResultPart) and p.call_id in orphaned)
                )
                if kept:
                    msgs[0] = Message("user", kept)
                else:
                    msgs.pop(0)
            continue
        if any(isinstance(p, ToolResultPart) for p in first.parts):
            kept = tuple(p for p in first.parts if not isinstance(p, ToolResultPart))
            if kept:
                msgs[0] = Message("user", kept)
            else:
                msgs.pop(0)
                continue
        break
    return msgs


def fit_history(
    messages: Sequence[Message], *, max_tokens: int, for_reply: bool
) -> tuple[Message, ...]:
    """Front-repair, trim to ``max_tokens`` (oldest first) and, for replies, end on a user
    message. The newest message is kept even if it alone exceeds the budget: dropping the
    message being answered would be worse than a long prompt."""
    msgs = list(messages)
    if for_reply:
        while msgs and msgs[-1].role == "assistant":
            msgs.pop()
    msgs = _repair_front(msgs)
    total = sum(estimate_tokens(m) for m in msgs)
    while len(msgs) > 1 and total > max_tokens:
        msgs.pop(0)
        msgs = _repair_front(msgs)
        total = sum(estimate_tokens(m) for m in msgs)
    history = tuple(msgs)
    validate_history(history)
    return history


# --- assembler ----------------------------------------------------------------------------


def _prompt_summary(prompt: OpenPrompt) -> PromptSummary:
    return PromptSummary(
        prompt_id=prompt.id,
        request_id=prompt.request_id,
        kind=prompt.kind.value,
        options=tuple(o.label for o in prompt.options),
        expires_at=prompt.expires_at,
        code=prompt.code,
    )


class PgContextAssembler:
    def __init__(
        self,
        db: Database,
        store: PgConversationStore,
        summarize: Summarize,
        *,
        clock: Clock | None = None,
    ) -> None:
        self._db = db
        self._store = store
        self._summarize = summarize
        self._clock = clock or SystemClock()

    async def assemble(
        self,
        conversation_id: uuid.UUID,
        *,
        channel: Channel,
        max_history_tokens: int,
        through_seq: int | None = None,
        for_reply: bool | None = None,
    ) -> ConversationContext:
        """See ``ContextAssembler.assemble``."""
        record = await self._store.get(conversation_id)
        events = await self._store.read_all(conversation_id, after_seq=record.summary_through_seq)
        if through_seq is not None:
            events = [e for e in events if e.seq <= through_seq]
        reply = for_reply if for_reply is not None else channel is not Channel.VOICE
        history = fit_history(
            events_to_messages(events), max_tokens=max_history_tokens, for_reply=reply
        )
        last_seq = events[-1].seq if events else record.summary_through_seq

        async with self._db.acquire() as conn:
            parties = await load_parties(conn, [record.party_id] if record.party_id else [])
            party = parties[0] if parties else None
            identity_row = await conn.fetchval(
                """
                SELECT payload FROM conversation_events
                WHERE conversation_id = $1 AND kind = 'identity.resolved'
                ORDER BY seq DESC LIMIT 1
                """,
                conversation_id,
            )
            identity = IdentityResolved.model_validate(identity_row) if identity_row else None
            occupancy = None
            if party is not None:
                active = party.active_occupancies
                if identity is not None and identity.unit_ref is not None:
                    occupancy = next(
                        (o for o in party.occupancies if o.unit_ref == identity.unit_ref), None
                    )
                if occupancy is None and len(active) == 1:
                    occupancy = active[0]
            if party is None:
                status = ResolutionStatus.UNKNOWN
            elif identity is not None and identity.party_id == party.id:
                status = ResolutionStatus(identity.status)
            else:
                status = ResolutionStatus.RESOLVED
            facts = CallerFacts(
                party_id=party.id if party else None,
                party_kind=party.kind if party else None,
                display_name=party.display_name if party else None,
                resolution=status,
                unit_ref=occupancy.unit_ref if occupancy else None,
                property_ref=occupancy.property_ref if occupancy else None,
                unit_label=occupancy.unit_label if occupancy else None,
                property_label=occupancy.property_label if occupancy else None,
            )
            unit_refs = [o.unit_ref for o in party.active_occupancies] if party else []
            rows = await conn.fetch(
                """
                SELECT r.id, r.title, r.category, r.severity, r.stage, r.scheduled_start,
                       r.updated_at, v.display_name AS vendor_name
                FROM maintenance_requests r
                LEFT JOIN parties v
                       ON v.portfolio_id = r.portfolio_id AND v.external_ref = r.assigned_vendor_ref
                WHERE r.portfolio_id = $1 AND r.closed_at IS NULL
                  AND NOT (r.stage = ANY($6::text[]))
                  AND (r.unit_ref = ANY($2::text[]) OR r.tenant_party_id = $3
                       OR r.conversation_id = $4
                       OR ($5::text IS NOT NULL AND r.assigned_vendor_ref = $5))
                ORDER BY r.updated_at DESC LIMIT $7
                """,
                record.portfolio_id,
                unit_refs,
                record.party_id,
                conversation_id,
                party.external_ref if party is not None and party.kind.value == "vendor" else None,
                [s.value for s in RequestStage if s.is_terminal],
                _MAX_OPEN_REQUESTS,
            )
            prompts = (
                await load_open_prompts(conn, record.party_id, now=self._clock.now())
                if record.party_id
                else []
            )

        return ConversationContext(
            conversation_id=conversation_id,
            portfolio_id=record.portfolio_id,
            channel=channel,
            facts=facts,
            summary=record.summary,
            history=history,
            open_requests=tuple(s for r in rows if (s := _request_summary(r)) is not None),
            through_seq=last_seq,
            open_prompts=tuple(_prompt_summary(p) for p in prompts),
        )

    async def refresh_summary(
        self, conversation_id: uuid.UUID, *, keep_recent_events: int = 12, min_new_events: int = 8
    ) -> bool:
        """Fold older events into the rolling summary; returns True if it advanced.

        The most recent ``keep_recent_events`` stay verbatim in history. The cut is moved
        back to the start of a user message so a tool pair or an exchange is not split
        between summary and history. Concurrent refreshers are resolved by the store's CAS
        on ``summary_through_seq``; the loser's work is discarded.
        """
        record = await self._store.get(conversation_id)
        events = await self._store.read_all(conversation_id, after_seq=record.summary_through_seq)
        if len(events) - keep_recent_events < min_new_events:
            return False
        cut = len(events) - keep_recent_events
        while cut > 0 and not isinstance(events[cut].payload, UserUtterance | MessageReceived):
            cut -= 1
        if cut <= 0:
            return False
        folded = events[:cut]
        messages = events_to_messages(folded)
        if messages:
            summary = await self._summarize(record.summary, messages)
        else:
            summary = record.summary or ""
        return await self._store.set_summary(
            conversation_id,
            summary,
            through_seq=folded[-1].seq,
            expected_previous_through_seq=record.summary_through_seq,
        )


def _request_summary(row: Any) -> RequestSummary | None:
    try:
        stage = RequestStage(row["stage"])
        severity = Severity(row["severity"])
    except ValueError:
        log.warning("unknown stage/severity in request projection", extra={"id": str(row["id"])})
        return None
    return RequestSummary(
        request_id=row["id"],
        title=row["title"],
        category=row["category"],
        severity=severity,
        stage=stage,
        scheduled_start=row["scheduled_start"],
        vendor_name=row["vendor_name"],
        updated_at=row["updated_at"],
    )


__all__ = [
    "PgContextAssembler",
    "Summarize",
    "estimate_tokens",
    "events_to_messages",
    "fit_history",
]
