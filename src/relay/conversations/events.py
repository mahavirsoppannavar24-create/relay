"""Conversation event log vocabulary.

A conversation is an append-only sequence of events with a gap-free per-conversation
sequence number. Events are facts ("the caller said X", "the caller heard Y", "an SMS was
queued"), never commands. ``kind`` strings are persisted; never rename one. New payload
fields must be optional so old events keep parsing.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

from relay.domain.enums import Channel, IssueCategory, Severity
from relay.domain.jsontypes import JsonValue
from relay.domain.refs import Actor


class _Payload(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class ConversationOpened(_Payload):
    kind: Literal["conversation.opened"] = "conversation.opened"
    trigger_channel: Channel
    reason: str


class IdentityResolved(_Payload):
    kind: Literal["identity.resolved"] = "identity.resolved"
    status: Literal["resolved", "ambiguous", "unknown"]
    party_id: uuid.UUID | None
    method: str
    """How resolution happened, e.g. ``"phone:cache"``, ``"phone:pms"``, ``"stated_unit"``."""
    unit_ref: str | None = None
    property_ref: str | None = None


class CallStarted(_Payload):
    kind: Literal["call.started"] = "call.started"
    call_session_id: uuid.UUID
    carrier: str
    carrier_call_id: str
    from_number: str | None
    to_number: str | None


class CallEnded(_Payload):
    kind: Literal["call.ended"] = "call.ended"
    call_session_id: uuid.UUID
    reason: str
    duration_ms: int
    turns: int


class UserUtterance(_Payload):
    kind: Literal["user.utterance"] = "user.utterance"
    turn_id: str
    text: str
    endpoint_reason: str
    confidence: float | None = None
    call_session_id: uuid.UUID | None = None


class AssistantUtterance(_Payload):
    """What the assistant produced and, separately, what the caller actually heard.

    ``heard_text`` is the only text that enters later dialogue history. For text channels
    it equals ``generated_text`` once the message is queued.
    """

    kind: Literal["assistant.utterance"] = "assistant.utterance"
    turn_id: str
    generated_text: str
    heard_text: str
    interrupted: bool
    call_session_id: uuid.UUID | None = None


class MessageReceived(_Payload):
    kind: Literal["message.received"] = "message.received"
    inbound_message_id: uuid.UUID
    provider: str
    provider_message_id: str
    from_address: str
    subject: str | None = None
    body: str
    sender_verified: bool = True
    """False for an e-mail whose From address could not be authenticated: the sender is
    then not identified from it, here or by the agent's tools."""
    sender_auth: str | None = None


class MessageQueued(_Payload):
    kind: Literal["message.queued"] = "message.queued"
    outbox_id: uuid.UUID
    channel: Channel
    recipient: str
    body: str
    subject: str | None = None
    purpose: str
    """Why it was sent, e.g. ``"dialogue_reply"``, ``"scheduling_offer"``,
    ``"emergency_guidance"``, ``"dropped_call_follow_up"``."""


class MessageStatusChanged(_Payload):
    kind: Literal["message.status"] = "message.status"
    outbox_id: uuid.UUID
    status: str


class ToolCalled(_Payload):
    kind: Literal["tool.called"] = "tool.called"
    turn_id: str
    call_id: str
    name: str
    arguments: dict[str, JsonValue]
    effect: Literal["read_only", "side_effecting"]
    idempotency_key: str


class ToolCompleted(_Payload):
    kind: Literal["tool.completed"] = "tool.completed"
    turn_id: str
    call_id: str
    name: str
    content: str
    is_error: bool
    cancelled: bool = False
    data: dict[str, JsonValue] | None = None


class SafetyDetected(_Payload):
    kind: Literal["safety.detected"] = "safety.detected"
    turn_id: str | None
    severity: Severity
    category: IssueCategory
    rule_ids: list[str]
    guidance_key: str | None
    guidance_delivered: bool


class RequestLinked(_Payload):
    kind: Literal["request.linked"] = "request.linked"
    request_id: uuid.UUID
    workflow_id: str
    relation: Literal["created", "duplicate_of", "follow_up"]


class PromptIssued(_Payload):
    kind: Literal["prompt.issued"] = "prompt.issued"
    prompt_id: uuid.UUID
    prompt_kind: str
    request_id: uuid.UUID


class PromptResolved(_Payload):
    kind: Literal["prompt.resolved"] = "prompt.resolved"
    prompt_id: uuid.UUID
    resolution: dict[str, JsonValue]


class HandoffRequested(_Payload):
    kind: Literal["handoff.requested"] = "handoff.requested"
    reason: str


type EventPayload = Annotated[
    ConversationOpened
    | IdentityResolved
    | CallStarted
    | CallEnded
    | UserUtterance
    | AssistantUtterance
    | MessageReceived
    | MessageQueued
    | MessageStatusChanged
    | ToolCalled
    | ToolCompleted
    | SafetyDetected
    | RequestLinked
    | PromptIssued
    | PromptResolved
    | HandoffRequested,
    Field(discriminator="kind"),
]


class EventKind(StrEnum):
    CONVERSATION_OPENED = "conversation.opened"
    IDENTITY_RESOLVED = "identity.resolved"
    CALL_STARTED = "call.started"
    CALL_ENDED = "call.ended"
    USER_UTTERANCE = "user.utterance"
    ASSISTANT_UTTERANCE = "assistant.utterance"
    MESSAGE_RECEIVED = "message.received"
    MESSAGE_QUEUED = "message.queued"
    MESSAGE_STATUS = "message.status"
    TOOL_CALLED = "tool.called"
    TOOL_COMPLETED = "tool.completed"
    SAFETY_DETECTED = "safety.detected"
    REQUEST_LINKED = "request.linked"
    PROMPT_ISSUED = "prompt.issued"
    PROMPT_RESOLVED = "prompt.resolved"
    HANDOFF_REQUESTED = "handoff.requested"


class NewEvent(BaseModel):
    """An event to append. ``event_id`` is chosen by the producer and makes appends
    idempotent: re-appending an existing ``event_id`` returns the stored event."""

    model_config = ConfigDict(frozen=True)

    event_id: uuid.UUID
    channel: Channel
    actor: Actor
    occurred_at: datetime
    payload: EventPayload
    causation_id: uuid.UUID | None = None
    correlation_id: uuid.UUID | None = None

    @property
    def kind(self) -> str:
        return self.payload.kind


class StoredEvent(NewEvent):
    conversation_id: uuid.UUID
    seq: int
    recorded_at: datetime
