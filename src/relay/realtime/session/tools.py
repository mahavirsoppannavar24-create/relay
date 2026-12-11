"""Tool execution and commit semantics.

* Read-only tools run inside the response scope with ``ToolSpec.timeout_s``; barge-in
  cancels them with the response.
* Side-effecting tools run in the session-scoped ``CommitGroup``. The response awaits them
  through ``asyncio.shield``, so cancelling the response never cancels a commit. The
  idempotency key is ``derive_key("tool.<name>", conversation_id, arguments)``; within a
  call the group runs each key once and later identical requests share that execution, and
  across processes the executor dedupes on the key.
* Executor infrastructure failures and timeouts become error results for the model; they
  never take the session down. A side-effecting timeout is reported as an unknown outcome,
  because the call may have taken effect.
* At hangup the group drains for ``tool_drain_timeout_s`` and then cancels what is left.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from datetime import timedelta

from relay.dialogue.protocols import ToolExecutor
from relay.dialogue.types import JsonValue, ToolCall, ToolContext, ToolEffect, ToolResult, ToolSpec
from relay.domain.clock import Clock
from relay.domain.enums import Channel
from relay.domain.ids import derive_key
from relay.observability import names
from relay.observability.instruments import tracer
from relay.realtime.contracts import SessionEvent, ToolFinished, ToolStarted

log = logging.getLogger(__name__)

type Emit = Callable[[SessionEvent], Awaitable[None]]


def tool_key(name: str, conversation_id: str, arguments: Mapping[str, JsonValue]) -> str:
    return derive_key(f"tool.{name}", conversation_id, dict(arguments))


def tool_context(
    *,
    portfolio_id: str,
    conversation_id: str,
    party_id: str | None,
    turn_id: str,
    key: str,
    spec: ToolSpec,
    clock: Clock,
) -> ToolContext:
    return ToolContext(
        portfolio_id=portfolio_id,
        conversation_id=conversation_id,
        channel=Channel.VOICE,
        turn_id=turn_id,
        party_id=party_id,
        idempotency_key=key,
        deadline=clock.now() + timedelta(seconds=spec.timeout_s),
    )


async def execute_tool(
    executor: ToolExecutor,
    call: ToolCall,
    spec: ToolSpec,
    ctx: ToolContext,
    *,
    emit: Emit,
    clock: Clock,
) -> ToolResult:
    """Run one call with its timeout, emitting ``ToolStarted``/``ToolFinished``.

    Cancellation propagates (read-only calls cancelled by barge-in); the controller emits
    their ``ToolFinished(cancelled=True)`` when it reconciles the response.
    """
    await emit(ToolStarted(ctx.turn_id, call, spec.effect, ctx.idempotency_key, clock.now()))
    with tracer().start_as_current_span(
        names.SPAN_VOICE_TOOL,
        attributes={names.ATTR_TOOL_NAME: call.name, names.ATTR_TURN_ID: ctx.turn_id},
    ) as span:
        try:
            async with asyncio.timeout(spec.timeout_s):
                result = await executor.execute(call, ctx)
            outcome = "error" if result.is_error else "ok"
        except TimeoutError:
            outcome = "timeout"
            if spec.effect is ToolEffect.SIDE_EFFECTING:
                content = "The operation timed out; it may or may not have taken effect."
            else:
                content = "The lookup timed out."
            result = ToolResult(call.call_id, content, is_error=True)
        except Exception as exc:  # infrastructure failure: report to the model, keep the call
            outcome = "failed"
            log.warning("tool.failed", extra={"tool": call.name, "error": repr(exc)})
            result = ToolResult(call.call_id, "The operation failed.", is_error=True)
        span.set_attribute(names.ATTR_OUTCOME, outcome)
    result = replace(result, call_id=call.call_id)
    await emit(ToolFinished(ctx.turn_id, call, result, False, clock.now()))
    return result


@dataclass(slots=True)
class _Commit:
    call: ToolCall
    turn_id: str
    task: asyncio.Task[ToolResult]


@dataclass(slots=True)
class DrainOutcome:
    cancelled: list[tuple[ToolCall, str]] = field(default_factory=list)
    """Calls still running at the drain deadline, with their turn ids."""


class CommitGroup:
    def __init__(self, executor: ToolExecutor, *, emit: Emit, clock: Clock) -> None:
        self._executor = executor
        self._emit = emit
        self._clock = clock
        self._tg: asyncio.TaskGroup | None = None
        self._ready = asyncio.Event()
        self._closing = asyncio.Event()
        self._finished = asyncio.Event()
        self._by_key: dict[str, asyncio.Task[ToolResult]] = {}
        self._commits: list[_Commit] = []
        self._drain_timeout_s = 0.0
        self.outcome = DrainOutcome()

    async def run(self, drain_timeout_s: float) -> None:
        self._drain_timeout_s = drain_timeout_s
        try:
            async with asyncio.TaskGroup() as tg:
                self._tg = tg
                self._ready.set()
                await self._closing.wait()
                self._tg = None
                running = [c for c in self._commits if not c.task.done()]
                if running:
                    _, pending = await asyncio.wait(
                        [c.task for c in running], timeout=self._drain_timeout_s
                    )
                    for commit in running:
                        if commit.task in pending:
                            commit.task.cancel()
                            self.outcome.cancelled.append((commit.call, commit.turn_id))
        finally:
            self._finished.set()

    def submit(self, call: ToolCall, spec: ToolSpec, ctx: ToolContext) -> asyncio.Task[ToolResult]:
        tg = self._tg
        if tg is None:
            raise RuntimeError("commit group is closed")
        # Shared only while the first execution is still running: the model re-asking for
        # the same effect after an interruption must not run it twice concurrently. Once it
        # has finished, an identical call is a new request against what may be a different
        # target by now (an operator rescheduled and the caller picks "2" again), and the
        # executor's own idempotency -- keyed by that target -- decides whether it repeats.
        existing = self._by_key.get(ctx.idempotency_key)
        if existing is None or existing.done():
            task = tg.create_task(
                execute_tool(self._executor, call, spec, ctx, emit=self._emit, clock=self._clock),
                name=f"commit:{call.name}",
            )
            self._by_key[ctx.idempotency_key] = task
        else:
            task = tg.create_task(
                self._share(existing, call, spec, ctx), name=f"commit:{call.name}"
            )
        self._commits.append(_Commit(call, ctx.turn_id, task))
        return task

    async def _share(
        self, existing: asyncio.Task[ToolResult], call: ToolCall, spec: ToolSpec, ctx: ToolContext
    ) -> ToolResult:
        """A repeated identical side-effecting call: report it, but do not execute again."""
        await self._emit(
            ToolStarted(ctx.turn_id, call, spec.effect, ctx.idempotency_key, self._clock.now())
        )
        result = replace(await asyncio.shield(existing), call_id=call.call_id)
        await self._emit(ToolFinished(ctx.turn_id, call, result, False, self._clock.now()))
        return result

    async def wait_ready(self) -> None:
        await self._ready.wait()

    async def drain(self) -> DrainOutcome:
        self._closing.set()
        await self._finished.wait()
        return self.outcome
