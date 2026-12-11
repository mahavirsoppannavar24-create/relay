"""Provider-independent dialogue (LLM) types shared by voice and text channels.

The message model mirrors the structural constraints of tool-using chat APIs (the Anthropic
Messages API in particular): a ``tool_use`` part in an assistant message must be answered by
a ``tool_result`` part with the same ``call_id`` at the start of the next user message.
Producers of history (the voice engine, context assembly) must uphold that invariant;
``validate_history`` checks it.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Literal

from relay.domain.enums import Channel
from relay.domain.jsontypes import JsonObject as JsonObject
from relay.domain.jsontypes import JsonValue as JsonValue

Role = Literal["user", "assistant"]


@dataclass(frozen=True, slots=True)
class TextPart:
    text: str


@dataclass(frozen=True, slots=True)
class ToolUsePart:
    call_id: str
    name: str
    arguments: Mapping[str, JsonValue]


@dataclass(frozen=True, slots=True)
class ToolResultPart:
    call_id: str
    content: str
    is_error: bool = False


type Part = TextPart | ToolUsePart | ToolResultPart


@dataclass(frozen=True, slots=True)
class Message:
    role: Role
    parts: tuple[Part, ...]

    @classmethod
    def user_text(cls, text: str) -> Message:
        return cls("user", (TextPart(text),))

    @classmethod
    def assistant_text(cls, text: str) -> Message:
        return cls("assistant", (TextPart(text),))

    @property
    def text(self) -> str:
        return "".join(p.text for p in self.parts if isinstance(p, TextPart))


class ToolEffect(StrEnum):
    READ_ONLY = "read_only"
    """May be cancelled at any time; has no externally visible effect."""

    SIDE_EFFECTING = "side_effecting"
    """Shielded from barge-in cancellation, carries an idempotency key, and its result is
    retained in history even when the utterance announcing it was interrupted."""


@dataclass(frozen=True, slots=True)
class ToolSpec:
    name: str
    description: str
    input_schema: Mapping[str, JsonValue]
    effect: ToolEffect
    timeout_s: float = 8.0


@dataclass(frozen=True, slots=True)
class ToolCall:
    call_id: str
    name: str
    arguments: Mapping[str, JsonValue]


@dataclass(frozen=True, slots=True)
class ToolResult:
    call_id: str
    content: str
    """Text returned to the model (concise, factual; never instructions to the model)."""
    is_error: bool = False
    data: Mapping[str, JsonValue] | None = None
    """Structured result for the event log and for callers; not sent to the model."""


class DialoguePurpose(StrEnum):
    """Lets the adapter select a model/latency profile per use (configuration, not code)."""

    VOICE = "voice"
    TEXT = "text"
    CLASSIFY = "classify"
    SUMMARIZE = "summarize"


@dataclass(frozen=True, slots=True)
class DialogueRequest:
    purpose: DialoguePurpose
    system: str
    messages: tuple[Message, ...]
    tools: tuple[ToolSpec, ...] = ()
    max_tokens: int = 1024
    temperature: float | None = None
    metadata: Mapping[str, str] = field(default_factory=dict)
    """Correlation identifiers for tracing (conversation id, turn id). Not sent as content."""


class StopReason(StrEnum):
    END_TURN = "end_turn"
    TOOL_USE = "tool_use"
    MAX_TOKENS = "max_tokens"
    STOP_SEQUENCE = "stop_sequence"
    REFUSAL = "refusal"
    OTHER = "other"


@dataclass(frozen=True, slots=True)
class Usage:
    input_tokens: int = 0
    output_tokens: int = 0


@dataclass(frozen=True, slots=True)
class TextDelta:
    text: str


@dataclass(frozen=True, slots=True)
class ToolCallRequested:
    """Emitted once the tool call's arguments are complete (never partially)."""

    call: ToolCall


@dataclass(frozen=True, slots=True)
class ResponseComplete:
    stop_reason: StopReason
    usage: Usage


type DialogueEvent = TextDelta | ToolCallRequested | ResponseComplete


@dataclass(frozen=True, slots=True)
class ToolContext:
    """Everything a tool needs to act on behalf of a conversation."""

    portfolio_id: str
    conversation_id: str
    channel: Channel
    turn_id: str
    party_id: str | None
    idempotency_key: str
    """Derived by the caller with ``derive_key("tool.<name>", conversation_id, <canonical
    arguments>)``: the same for every identical call in the conversation. Within one voice
    call the session runs identical side-effecting calls once and shares the result (the
    model re-asking after an interruption). Executors decide what the key means for each
    effect: one that must not repeat across turns uses it as is (a reported issue), one
    that a later turn may legitimately repeat binds it to the call and turn as well."""
    deadline: datetime | None = None


class HistoryInvalid(ValueError):
    pass


def validate_history(messages: Sequence[Message]) -> None:
    """Check role alternation and tool_use/tool_result pairing.

    Raises ``HistoryInvalid`` describing the first violation.
    """
    if messages and messages[0].role != "user":
        raise HistoryInvalid("history must start with a user message")
    pending: set[str] = set()
    for i, msg in enumerate(messages):
        if i and messages[i - 1].role == msg.role:
            raise HistoryInvalid(f"message {i}: consecutive {msg.role} messages")
        if not msg.parts:
            raise HistoryInvalid(f"message {i}: empty message")
        if msg.role == "user":
            results = [p.call_id for p in msg.parts if isinstance(p, ToolResultPart)]
            if set(results) != pending:
                raise HistoryInvalid(
                    f"message {i}: tool results {sorted(results)} do not answer "
                    f"pending tool calls {sorted(pending)}"
                )
            lead = msg.parts[: len(results)]
            if any(not isinstance(p, ToolResultPart) for p in lead):
                raise HistoryInvalid(f"message {i}: tool results must precede other parts")
            pending = set()
            if any(isinstance(p, ToolUsePart) for p in msg.parts):
                raise HistoryInvalid(f"message {i}: user message contains tool_use")
        else:
            if any(isinstance(p, ToolResultPart) for p in msg.parts):
                raise HistoryInvalid(f"message {i}: assistant message contains tool_result")
            pending = {p.call_id for p in msg.parts if isinstance(p, ToolUsePart)}
    if pending:
        raise HistoryInvalid(f"unanswered tool calls at end of history: {sorted(pending)}")
