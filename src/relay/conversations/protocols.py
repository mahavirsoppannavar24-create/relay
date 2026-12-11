"""Cross-channel continuity seams: event store, identity resolution, context assembly,
inbound routing and text replies."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Protocol

from relay.conversations.events import NewEvent, StoredEvent
from relay.dialogue.types import Message
from relay.domain.enums import Channel, ContactKind, PartyKind, RequestStage, Severity
from relay.policy.model import Policy


@dataclass(frozen=True, slots=True)
class ConversationRecord:
    id: uuid.UUID
    portfolio_id: uuid.UUID
    party_id: uuid.UUID | None
    origin_address: str
    status: str
    opened_at: datetime
    last_event_at: datetime
    last_seq: int
    summary: str | None
    summary_through_seq: int


class ConversationStore(Protocol):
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
        """Return the open conversation to continue, or open a new one (appending
        ``conversation.opened``); the boolean is True when one was created.

        A conversation continues when its last event is within ``continuity_window`` and it
        belongs to ``party_id`` -- or, when the contact is unresolved (``party_id=None``),
        when it is itself unresolved and was opened from the same ``origin_address``
        (E.164 phone or lower-case email). A dropped call from an unknown number therefore
        continues by SMS from that number."""
        ...

    async def get(self, conversation_id: uuid.UUID) -> ConversationRecord: ...

    async def append(
        self, conversation_id: uuid.UUID, events: Sequence[NewEvent]
    ) -> list[StoredEvent]:
        """Append atomically with gap-free sequence numbers. Events whose ``event_id``
        already exists are not re-inserted; their stored form is returned in place."""
        ...

    async def read(
        self, conversation_id: uuid.UUID, *, after_seq: int = 0, limit: int = 500
    ) -> list[StoredEvent]: ...

    async def attach_party(self, conversation_id: uuid.UUID, party_id: uuid.UUID) -> None:
        """Late identity resolution (e.g. caller stated their unit)."""
        ...

    async def set_summary(
        self,
        conversation_id: uuid.UUID,
        summary: str,
        *,
        through_seq: int,
        expected_previous_through_seq: int,
    ) -> bool:
        """Compare-and-set the rolling summary; False if another writer advanced it."""
        ...


class ResolutionStatus(StrEnum):
    RESOLVED = "resolved"
    AMBIGUOUS = "ambiguous"
    UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class Occupancy:
    lease_ref: str
    unit_ref: str
    property_ref: str
    unit_label: str
    property_label: str
    status: str


@dataclass(frozen=True, slots=True)
class PartyRecord:
    id: uuid.UUID
    portfolio_id: uuid.UUID
    kind: PartyKind
    display_name: str
    external_ref: str | None
    phones: tuple[str, ...]
    emails: tuple[str, ...]
    occupancies: tuple[Occupancy, ...]

    @property
    def active_occupancies(self) -> tuple[Occupancy, ...]:
        return tuple(o for o in self.occupancies if o.status == "active")


@dataclass(frozen=True, slots=True)
class IdentityResolution:
    status: ResolutionStatus
    party: PartyRecord | None
    candidates: tuple[PartyRecord, ...]
    occupancy: Occupancy | None
    """The occupancy the conversation is about; ``None`` when ambiguous across units."""
    method: str
    stale: bool = False
    """True when the PMS could not be reached and a cached record older than the refresh
    interval was used."""


class IdentityResolver(Protocol):
    async def resolve(
        self, *, portfolio_id: uuid.UUID, kind: ContactKind, address: str
    ) -> IdentityResolution: ...

    async def narrow(self, resolution: IdentityResolution, *, stated: str) -> IdentityResolution:
        """Narrow an ambiguous resolution using something the person said (unit number,
        street address, name). Never widens; returns the input unchanged if nothing
        matches uniquely."""
        ...


@dataclass(frozen=True, slots=True)
class CallerFacts:
    party_id: uuid.UUID | None
    party_kind: PartyKind | None
    display_name: str | None
    resolution: ResolutionStatus
    unit_ref: str | None
    property_ref: str | None
    unit_label: str | None
    property_label: str | None


@dataclass(frozen=True, slots=True)
class RequestSummary:
    request_id: uuid.UUID
    title: str
    category: str
    severity: Severity
    stage: RequestStage
    scheduled_start: datetime | None
    vendor_name: str | None
    updated_at: datetime


@dataclass(frozen=True, slots=True)
class PromptSummary:
    """An unresolved question the party was sent and may be answering (``pending_prompts``)."""

    prompt_id: uuid.UUID
    request_id: uuid.UUID
    kind: str
    """``slot_selection``, ``vendor_offer``, ``completion_check`` or ``verification``."""
    options: tuple[str, ...]
    """Human-readable labels of the offered choices, in offer order (option 1 first)."""
    expires_at: datetime
    code: str | None = None


@dataclass(frozen=True, slots=True)
class ConversationContext:
    conversation_id: uuid.UUID
    portfolio_id: uuid.UUID
    channel: Channel
    facts: CallerFacts
    summary: str | None
    history: tuple[Message, ...]
    """Valid dialogue history (``relay.dialogue.types.validate_history`` holds) ending with
    a user message when assembled for a reply."""
    open_requests: tuple[RequestSummary, ...]
    through_seq: int
    open_prompts: tuple[PromptSummary, ...] = ()
    """The party's unresolved, unexpired prompts, newest first."""


class ContextAssembler(Protocol):
    async def assemble(
        self,
        conversation_id: uuid.UUID,
        *,
        channel: Channel,
        max_history_tokens: int,
        through_seq: int | None = None,
        for_reply: bool | None = None,
    ) -> ConversationContext:
        """``through_seq`` bounds the history (a reply to event N must not see events
        recorded after it). ``for_reply`` (default: true for text channels) trims the
        history so it ends with a user message; a voice call's opening context may end with
        an assistant turn because the engine speaks next."""
        ...


class SystemPromptBuilder(Protocol):
    def build(self, *, policy: Policy, context: ConversationContext) -> str: ...


class RouteOutcome(StrEnum):
    WORKFLOW_SIGNALLED = "workflow_signalled"
    PROMPT_RESOLVED = "prompt_resolved"
    DIALOGUE_REPLY = "dialogue_reply"
    CLARIFICATION_SENT = "clarification_sent"
    """A reply that looked like a prompt answer but could not be used; a deterministic
    clarification was sent and nothing was signalled."""
    EMERGENCY_ESCALATED = "emergency_escalated"
    UNROUTABLE = "unroutable"


class InboundRouter(Protocol):
    async def route(self, inbound_message_id: uuid.UUID) -> RouteOutcome:
        """Route one recorded inbound message. Must be idempotent: the inbox processor
        re-delivers a message whose previous attempt crashed after partial work."""
        ...


class TextResponder(Protocol):
    async def respond(self, *, context: ConversationContext, trigger: StoredEvent) -> None:
        """Run a dialogue turn for an inbound text message and enqueue the reply (outbox),
        recording tool and assistant events. Idempotent on ``trigger.event_id``."""
        ...


def window_contains(last_event_at: datetime, now: datetime, window: timedelta) -> bool:
    return now - last_event_at <= window


__all__ = [
    "CallerFacts",
    "ContextAssembler",
    "ConversationContext",
    "ConversationRecord",
    "ConversationStore",
    "IdentityResolution",
    "IdentityResolver",
    "InboundRouter",
    "NewEvent",
    "Occupancy",
    "PartyRecord",
    "PromptSummary",
    "RequestSummary",
    "ResolutionStatus",
    "RouteOutcome",
    "StoredEvent",
    "SystemPromptBuilder",
    "TextResponder",
    "window_contains",
]
