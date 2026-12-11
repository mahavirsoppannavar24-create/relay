"""The session's dialogue history, kept valid for ``validate_history`` at all times.

Rules:

* Assistant turns contain what the caller heard, not what was generated.
* A cancelled read-only ``tool_use`` is dropped by the caller of ``add_assistant``.
* A side-effecting ``tool_use`` stays even when the speech around it was interrupted; its
  ``tool_result`` may still be running in the commit group, so results are stored as
  pending slots and resolved when the next request is built. The results lead the next user
  message (or form a results-only user message if the assistant speaks again first).
* Consecutive user turns (a response cancelled before it said anything) merge into one
  message; consecutive assistant speech (guidance followed by the model's reply) merges too.
* Speech that cannot be anchored after a user message (a greeting on a conversation with no
  history; histories must start with a user message) is kept as a note that the engine adds
  to the system prompt, so the model still knows what it already said.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass

from relay.dialogue.types import (
    Message,
    Part,
    Role,
    TextPart,
    ToolResult,
    ToolResultPart,
    ToolUsePart,
    validate_history,
)

type PendingResult = ToolResult | asyncio.Task[ToolResult]


@dataclass(slots=True)
class _Slot:
    call_id: str
    result: PendingResult


type _DraftPart = Part | _Slot


@dataclass(slots=True)
class _Draft:
    role: Role
    parts: list[_DraftPart]


def _resolve(slot: _Slot) -> ToolResultPart:
    result = slot.result
    if isinstance(result, asyncio.Task):
        if not result.done():
            raise RuntimeError(f"tool result {slot.call_id} is still pending")
        if result.cancelled():
            return ToolResultPart(
                slot.call_id, "The operation was interrupted; its outcome is unknown.", True
            )
        error = result.exception()
        if error is not None:
            return ToolResultPart(slot.call_id, "The operation failed.", True)
        result = result.result()
    return ToolResultPart(slot.call_id, result.content, result.is_error)


class ConversationHistory:
    def __init__(self, initial: Sequence[Message]) -> None:
        validate_history(initial)
        self._drafts: list[_Draft] = [_Draft(m.role, list(m.parts)) for m in initial]
        self._dangling: list[_Slot] = []
        """Results answering the last assistant message's tool calls."""
        self.notes: list[str] = []

    # -- mutation

    def add_user_text(self, text: str) -> None:
        if self._dangling:
            self._drafts.append(_Draft("user", [*self._dangling, TextPart(text)]))
            self._dangling = []
            return
        last = self._drafts[-1] if self._drafts else None
        if last is not None and last.role == "user":
            last.parts = _append_text(last.parts, text)
            return
        self._drafts.append(_Draft("user", [TextPart(text)]))

    def add_assistant(
        self, parts: Sequence[TextPart | ToolUsePart], results: Sequence[tuple[str, PendingResult]]
    ) -> None:
        """Append one assistant message's worth of parts. ``results`` must answer exactly
        the ``ToolUsePart``s in ``parts``."""
        uses = {p.call_id for p in parts if isinstance(p, ToolUsePart)}
        if uses != {call_id for call_id, _ in results}:
            raise ValueError("results must answer exactly the tool calls in parts")
        if not parts:
            return
        if not self._drafts:
            if uses:
                raise ValueError("a tool call cannot precede the first user message")
            text = " ".join(p.text for p in parts if isinstance(p, TextPart)).strip()
            if text:
                self.notes.append(text)
            return
        if self._dangling:
            self._drafts.append(_Draft("user", list(self._dangling)))
            self._dangling = []
        last = self._drafts[-1]
        if last.role == "assistant":
            for part in parts:
                if isinstance(part, TextPart):
                    last.parts = _append_text(last.parts, part.text)
                else:
                    last.parts.append(part)
        else:
            self._drafts.append(_Draft("assistant", list(parts)))
        self._dangling = [_Slot(call_id, result) for call_id, result in results]

    # -- reading

    def has_unresolved(self) -> bool:
        return any(
            isinstance(part, _Slot)
            and isinstance(part.result, asyncio.Task)
            and not part.result.done()
            for part in self._all_slots()
        )

    async def settle(self) -> None:
        """Wait for pending side-effecting results. They run in the session's commit group,
        so the wait is shielded: cancelling the waiter never cancels a commit."""
        tasks = [
            slot.result
            for slot in self._all_slots()
            if isinstance(slot.result, asyncio.Task) and not slot.result.done()
        ]
        if tasks:
            await asyncio.shield(asyncio.gather(*tasks, return_exceptions=True))

    def snapshot(self) -> tuple[Message, ...]:
        """Committed history as messages; raises if a tool result is still pending."""
        messages = tuple(
            Message(d.role, tuple(_resolve(p) if isinstance(p, _Slot) else p for p in d.parts))
            for d in self._drafts
        )
        if self._dangling:
            tail = tuple(_resolve(s) for s in self._dangling)
            messages = (*messages, Message("user", tail))
        return messages

    def preview_with_user(self, text: str) -> tuple[Message, ...]:
        """The history as it would be after ``add_user_text(text)``, without mutating."""
        messages = list(self.snapshot())
        if messages and messages[-1].role == "user":
            parts: list[_DraftPart] = list(messages[-1].parts)
            merged = tuple(p for p in _append_text(parts, text) if not isinstance(p, _Slot))
            messages[-1] = Message("user", merged)
        else:
            messages.append(Message.user_text(text))
        return tuple(messages)

    def _all_slots(self) -> list[_Slot]:
        slots = [p for d in self._drafts for p in d.parts if isinstance(p, _Slot)]
        return slots + self._dangling


def _append_text(parts: list[_DraftPart], text: str) -> list[_DraftPart]:
    text = text.strip()
    if not text:
        return parts
    if parts and isinstance(parts[-1], TextPart):
        return [*parts[:-1], TextPart(f"{parts[-1].text.rstrip()} {text}".strip())]
    return [*parts, TextPart(text)]
