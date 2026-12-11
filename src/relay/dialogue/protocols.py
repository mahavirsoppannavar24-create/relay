"""Dialogue model and tool execution seams."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from typing import Protocol

from relay.dialogue.types import (
    DialogueEvent,
    DialogueRequest,
    ToolCall,
    ToolContext,
    ToolResult,
    ToolSpec,
)
from relay.domain.enums import Channel


class DialogueModel(Protocol):
    """Streaming LLM with tool use.

    ``stream`` returns an async context manager so that the provider stream is always
    closed by the caller's scope: leaving the ``async with`` block (normally, by exception,
    or by cancellation) must abort the underlying HTTP stream before ``__aexit__`` returns.

    Event contract:

    * zero or more ``TextDelta`` and ``ToolCallRequested`` in generation order;
    * exactly one terminal ``ResponseComplete`` on success, after which iteration ends;
    * provider failures raise ``ProviderError`` (``retryable`` set appropriately) from the
      iterator; they are never converted into text.
    """

    @property
    def name(self) -> str: ...

    def stream(
        self, request: DialogueRequest
    ) -> AbstractAsyncContextManager[AsyncIterator[DialogueEvent]]: ...


class ToolExecutor(Protocol):
    """Executes the tools offered to the dialogue model on a given channel."""

    def specs(self, channel: Channel) -> tuple[ToolSpec, ...]: ...

    async def execute(self, call: ToolCall, ctx: ToolContext) -> ToolResult:
        """Run one tool call.

        Must return a ``ToolResult`` (``is_error=True`` for domain failures such as an
        unknown request id) and raise only for infrastructure failures. Implementations of
        side-effecting tools must be idempotent on ``ctx.idempotency_key``.
        """
        ...
