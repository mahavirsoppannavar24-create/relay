"""``DialogueModel`` over the Anthropic Messages API (streaming, tool use, prompt caching).

Design points that are not obvious from the protocol:

* **Raw event stream, own accumulation.** The adapter consumes the low-level SSE events
  (``messages.create(stream=True)``) rather than the SDK's accumulating helper. Tool inputs
  arrive as ``input_json_delta`` fragments; they are concatenated and parsed strictly with
  ``json.loads`` at ``content_block_stop`` so that a malformed input is a ``ProviderError``
  instead of a silently repaired partial object. The one exception is a tool input cut off
  by ``max_tokens``: the API reports that only in the following ``message_delta``, so a parse
  failure is held until then and the response completes with ``StopReason.MAX_TOKENS``
  (without the truncated call) when that is the reason.

* **Retries are ours and stop at the first yielded event.** The SDK client is built with
  ``max_retries=0``. Retryable failures (429, 408/409, 5xx including 529 ``overloaded``,
  connection errors, an ``error`` SSE event such as ``overloaded_error``) are retried with
  full-jitter exponential backoff, honouring ``retry-after``/``retry-after-ms`` and
  ``x-should-retry`` -- but only while nothing has been handed to the consumer. Once a
  ``TextDelta`` has gone to a TTS engine or an SMS draft it cannot be taken back, so any later
  failure ends the stream with a ``ProviderError`` and the caller decides what to do.
  Generation has no external side effects, so errors are never ``ambiguous``.

* **Two deadlines.** ``AnthropicSettings.timeout_s`` bounds the whole stream including
  retries and backoff; ``first_event_timeout_s`` bounds each attempt's wait for the first
  provider event (``message_start``), which detects a stuck connection or queue quickly
  without penalising a model that thinks before its first token.

* **Close on every exit path.** The HTTP response is closed in the context manager's exit,
  shielded so that a second cancellation cannot leave the connection open.

* **Prompt caching.** ``cache_control`` breakpoints sit on the last tool definition and on
  the system prompt (render order is tools, system, messages), plus top-level automatic
  caching so multi-round tool loops reuse the growing message prefix. Callers keep the
  system prompt and tool list byte-stable within a conversation.

* **Reasoning replay within a tool loop.** Current models may return ``thinking`` blocks
  (with signatures) before ``tool_use`` blocks, and the API expects them back unchanged while
  the tool loop continues. The provider-neutral ``Message`` has no place for them, so the
  adapter keeps a bounded in-process ledger keyed by the assistant turn's tool call ids and
  re-inserts the native blocks when the same turn is sent back verbatim. Only the current tool
  loop (assistant turns after the last user turn that contains text) is replayed, and only
  when every assistant turn in it is found unchanged in the ledger; otherwise no reasoning
  blocks are sent. Dropping all, or a leading run, of earlier reasoning blocks is accepted by
  the API's history check; dropping one from the middle is not, which is what the
  all-or-nothing rule prevents. A process restart loses the ledger, which only costs the
  model its earlier reasoning.

* **Privacy.** Message content is never logged. Logs carry purpose, model, attempt, stop
  reason, token counts, request ids and the correlation ids from ``DialogueRequest.metadata``.
"""

from __future__ import annotations

import asyncio
import contextlib
import email.utils
import json
import logging
import random
import time
from collections import OrderedDict
from collections.abc import AsyncGenerator, AsyncIterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, cast

import anthropic
import httpx2
from anthropic import AsyncAnthropic, AsyncStream
from anthropic.types import (
    InputJSONDelta,
    RawContentBlockDeltaEvent,
    RawContentBlockStartEvent,
    RawContentBlockStopEvent,
    RawMessageDeltaEvent,
    RawMessageStartEvent,
    RawMessageStopEvent,
    RawMessageStreamEvent,
    RedactedThinkingBlock,
    SignatureDelta,
    TextBlock,
    ThinkingBlock,
    ThinkingDelta,
    ToolUseBlock,
)
from anthropic.types import TextDelta as SdkTextDelta

from relay.config.settings import AnthropicSettings
from relay.dialogue.types import (
    DialogueEvent,
    DialoguePurpose,
    DialogueRequest,
    JsonValue,
    Message,
    ResponseComplete,
    StopReason,
    TextDelta,
    TextPart,
    ToolCall,
    ToolCallRequested,
    ToolResultPart,
    ToolSpec,
    ToolUsePart,
    Usage,
    validate_history,
)
from relay.domain.errors import CapabilityUnavailable, ProviderError, ProviderTimeout, RateLimited
from relay.domain.ids import canonical_json
from relay.observability import instruments, names

PROVIDER = "anthropic"

log = logging.getLogger(__name__)

Effort = Literal["low", "medium", "high", "xhigh", "max"]
type ApiBlock = dict[str, Any]

_EPHEMERAL: dict[str, str] = {"type": "ephemeral"}
_RETRYABLE_ERROR_TYPES = frozenset({"overloaded_error", "api_error", "rate_limit_error"})


# --- configuration -------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class PurposeProfile:
    """Per-purpose request shaping beyond the model id (which comes from settings).

    ``effort`` is sent as ``output_config.effort``; ``None`` omits it (model default).
    ``thinking`` is sent verbatim as the ``thinking`` parameter; ``None`` omits it, which
    on current models means adaptive thinking. Neither is model-gated here: a model that
    rejects a value returns a 400, surfaced as a non-retryable ``ProviderError``.
    """

    effort: Effort | None = None
    thinking: Mapping[str, JsonValue] | None = None


DEFAULT_PROFILES: Mapping[DialoguePurpose, PurposeProfile] = {
    # Spoken replies: latency dominates; short answers.
    DialoguePurpose.VOICE: PurposeProfile(effort="low"),
    DialoguePurpose.TEXT: PurposeProfile(effort="medium"),
    DialoguePurpose.CLASSIFY: PurposeProfile(effort="low"),
    DialoguePurpose.SUMMARIZE: PurposeProfile(effort="low"),
}


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int = 3
    """Total attempts including the first."""
    base_delay_s: float = 0.25
    max_delay_s: float = 4.0

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if self.base_delay_s < 0 or self.max_delay_s < self.base_delay_s:
            raise ValueError("require 0 <= base_delay_s <= max_delay_s")

    def backoff(self, failed_attempt: int, rng: random.Random) -> float:
        """Full-jitter exponential backoff after attempt number ``failed_attempt`` (1-based)."""
        cap = min(self.max_delay_s, self.base_delay_s * (2 ** (failed_attempt - 1)))
        return rng.uniform(0.0, cap)


# --- reasoning ledger ------------------------------------------------------------------------


type _Fingerprint = tuple[str, tuple[tuple[str, str, str], ...]]


def _fingerprint(
    text: str, tool_uses: Sequence[tuple[str, str, Mapping[str, Any]]]
) -> _Fingerprint:
    return (text, tuple((cid, name, canonical_json(dict(args))) for cid, name, args in tool_uses))


def _message_fingerprint(message: Message) -> _Fingerprint:
    uses = [(p.call_id, p.name, p.arguments) for p in message.parts if isinstance(p, ToolUsePart)]
    return _fingerprint(message.text, uses)


@dataclass(frozen=True, slots=True)
class _LedgerEntry:
    fingerprint: _Fingerprint
    content: tuple[ApiBlock, ...]


class _ReasoningLedger:
    """Bounded LRU of native assistant content for turns that ended in tool use."""

    def __init__(self, capacity: int) -> None:
        self._capacity = capacity
        self._entries: OrderedDict[tuple[str, ...], _LedgerEntry] = OrderedDict()

    def record(self, call_ids: tuple[str, ...], entry: _LedgerEntry) -> None:
        self._entries[call_ids] = entry
        self._entries.move_to_end(call_ids)
        while len(self._entries) > self._capacity:
            self._entries.popitem(last=False)

    def lookup(self, message: Message) -> tuple[ApiBlock, ...] | None:
        ids = tuple(p.call_id for p in message.parts if isinstance(p, ToolUsePart))
        if not ids:
            return None
        entry = self._entries.get(ids)
        if entry is None or entry.fingerprint != _message_fingerprint(message):
            return None
        self._entries.move_to_end(ids)
        return entry.content

    def __len__(self) -> int:
        return len(self._entries)


# --- request mapping -------------------------------------------------------------------------


def _neutral_blocks(message: Message) -> list[ApiBlock]:
    blocks: list[ApiBlock] = []
    for part in message.parts:
        if isinstance(part, TextPart):
            # The API rejects empty text blocks; whitespace-only assistant text carries
            # nothing the model needs back.
            if not part.text or (message.role == "assistant" and not part.text.strip()):
                continue
            blocks.append({"type": "text", "text": part.text})
        elif isinstance(part, ToolUsePart):
            blocks.append(
                {
                    "type": "tool_use",
                    "id": part.call_id,
                    "name": part.name,
                    "input": dict(part.arguments),
                }
            )
        else:
            result: ApiBlock = {
                "type": "tool_result",
                "tool_use_id": part.call_id,
                "content": part.content,
            }
            if part.is_error:
                result["is_error"] = True
            blocks.append(result)
    return blocks


def _current_tool_loop_start(messages: Sequence[Message]) -> int:
    """Index of the first message after the last user turn that carries more than tool
    results -- i.e. where the tool loop currently being continued began."""
    start = 0
    for i, msg in enumerate(messages):
        if msg.role == "user" and any(not isinstance(p, ToolResultPart) for p in msg.parts):
            start = i + 1
    return start


def build_api_messages(
    messages: Sequence[Message], ledger: _ReasoningLedger | None = None
) -> list[dict[str, Any]]:
    """Map provider-neutral history to Messages API ``messages`` (validated first)."""
    validate_history(messages)
    replay: dict[int, tuple[ApiBlock, ...]] = {}
    if ledger is not None:
        loop = range(_current_tool_loop_start(messages), len(messages))
        found = {i: ledger.lookup(messages[i]) for i in loop if messages[i].role == "assistant"}
        if found and all(v is not None for v in found.values()):
            replay = {i: v for i, v in found.items() if v is not None}
    out: list[dict[str, Any]] = []
    for i, msg in enumerate(messages):
        blocks = [dict(b) for b in replay[i]] if i in replay else _neutral_blocks(msg)
        if not blocks:
            raise ValueError(f"message {i} has no content the API accepts (empty text only)")
        out.append({"role": msg.role, "content": blocks})
    return out


def build_api_tools(tools: Sequence[ToolSpec]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for spec in tools:
        schema = dict(spec.input_schema)
        if schema.get("type") != "object":
            raise ValueError(f"tool {spec.name!r}: input_schema must be a JSON object schema")
        out.append({"name": spec.name, "description": spec.description, "input_schema": schema})
    if out:
        out[-1]["cache_control"] = dict(_EPHEMERAL)
    return out


# --- error classification ---------------------------------------------------------------------


def _retry_after_s(headers: Mapping[str, str]) -> float | None:
    raw_ms = headers.get("retry-after-ms")
    if raw_ms:
        with contextlib.suppress(ValueError):
            return max(0.0, float(raw_ms) / 1000.0)
    raw = headers.get("retry-after")
    if not raw:
        return None
    try:
        return max(0.0, float(raw))
    except ValueError:
        parsed = email.utils.parsedate_tz(raw)
        if parsed is None:
            return None
        return max(0.0, email.utils.mktime_tz(parsed) - time.time())


def _classify(exc: BaseException) -> tuple[ProviderError, float | None]:
    """Map an SDK / transport exception to ``ProviderError`` plus an optional retry-after."""
    if isinstance(exc, ProviderError):
        return exc, getattr(exc, "retry_after_s", None)
    if isinstance(exc, anthropic.APIStatusError):
        status = exc.status_code
        etype = exc.type or ""
        headers = exc.response.headers
        retry_after = _retry_after_s(headers)
        detail = f"HTTP {status}" + (f" {etype}" if etype else "")
        if exc.request_id:
            detail += f" (request {exc.request_id})"
        should = headers.get("x-should-retry")
        if status == 429 or etype == "rate_limit_error":
            rl = RateLimited(PROVIDER, detail, retry_after_s=retry_after)
            rl.provider_code = etype or None
            return rl, retry_after
        if should == "true":
            retryable = True
        elif should == "false":
            retryable = False
        else:
            retryable = status in (408, 409) or status >= 500 or etype in _RETRYABLE_ERROR_TYPES
        return (
            ProviderError(
                PROVIDER,
                detail,
                # An in-stream ``error`` event arrives on an HTTP 200 response.
                status=None if status == 200 else status,
                retryable=retryable,
                provider_code=etype or None,
            ),
            retry_after,
        )
    if isinstance(exc, anthropic.APITimeoutError):
        return ProviderTimeout(PROVIDER, "request timed out", ambiguous=False), None
    if isinstance(exc, anthropic.APIConnectionError):
        return ProviderError(PROVIDER, "connection error", retryable=True), None
    if isinstance(exc, httpx2.HTTPError):
        return ProviderError(
            PROVIDER, f"stream transport error: {type(exc).__name__}", retryable=True
        ), None
    if isinstance(exc, anthropic.APIError):
        return ProviderError(PROVIDER, f"unexpected response: {type(exc).__name__}"), None
    raise TypeError(f"not a provider failure: {type(exc).__name__}")  # pragma: no cover


_STOP_REASONS: Mapping[str, StopReason] = {
    "end_turn": StopReason.END_TURN,
    "tool_use": StopReason.TOOL_USE,
    "max_tokens": StopReason.MAX_TOKENS,
    "stop_sequence": StopReason.STOP_SEQUENCE,
    "refusal": StopReason.REFUSAL,
}


# --- event translation ------------------------------------------------------------------------


@dataclass
class _Block:
    kind: str
    text: list[str] = field(default_factory=list)
    tool_id: str = ""
    tool_name: str = ""
    json_parts: list[str] = field(default_factory=list)
    signature: str = ""
    data: str = ""
    arguments: dict[str, JsonValue] | None = None


class _Translator:
    """Turns one attempt's raw SSE events into ``DialogueEvent``s."""

    def __init__(self) -> None:
        self.blocks: dict[int, _Block] = {}
        self.started = False
        self.complete = False
        self.input_tokens = 0
        self.output_tokens = 0
        self.stop_reason: str | None = None
        self.request_id: str | None = None
        self._unparseable: list[str] = []
        self._unreplayable = False

    def feed(self, event: object) -> list[DialogueEvent]:
        # ``object``: the SDK may hand over event types newer than its declared union.
        if isinstance(event, RawMessageStartEvent):
            self.started = True
            usage = event.message.usage
            self.input_tokens = (
                usage.input_tokens
                + (usage.cache_creation_input_tokens or 0)
                + (usage.cache_read_input_tokens or 0)
            )
            self.output_tokens = usage.output_tokens
            return []
        if isinstance(event, RawContentBlockStartEvent):
            return self._start(event)
        if isinstance(event, RawContentBlockDeltaEvent):
            return self._delta(event)
        if isinstance(event, RawContentBlockStopEvent):
            return self._stop(event.index)
        if isinstance(event, RawMessageDeltaEvent):
            if event.delta.stop_reason is not None:
                self.stop_reason = event.delta.stop_reason
            # Usage in message_delta is cumulative.
            self.output_tokens = event.usage.output_tokens
            if event.usage.input_tokens is not None:
                self.input_tokens = (
                    event.usage.input_tokens
                    + (event.usage.cache_creation_input_tokens or 0)
                    + (event.usage.cache_read_input_tokens or 0)
                )
            return []
        if isinstance(event, RawMessageStopEvent):
            return self._finish()
        return []  # unknown event types are ignored per the API's versioning policy

    def _start(self, event: RawContentBlockStartEvent) -> list[DialogueEvent]:
        block = event.content_block
        if isinstance(block, TextBlock):
            self.blocks[event.index] = _Block("text", text=[block.text] if block.text else [])
            return [TextDelta(block.text)] if block.text else []
        if isinstance(block, ToolUseBlock):
            self.blocks[event.index] = _Block("tool_use", tool_id=block.id, tool_name=block.name)
            return []
        if isinstance(block, ThinkingBlock):
            self.blocks[event.index] = _Block(
                "thinking",
                text=[block.thinking] if block.thinking else [],
                signature=block.signature,
            )
            return []
        if isinstance(block, RedactedThinkingBlock):
            self.blocks[event.index] = _Block("redacted_thinking", data=block.data)
            return []
        # Server tool blocks, fallback markers and future types: nothing to surface, and a
        # turn containing them cannot be replayed from the neutral history.
        self._unreplayable = True
        self.blocks[event.index] = _Block("other")
        return []

    def _delta(self, event: RawContentBlockDeltaEvent) -> list[DialogueEvent]:
        block = self.blocks.get(event.index)
        if block is None:
            raise ProviderError(
                PROVIDER, f"delta for unknown content block {event.index}", retryable=True
            )
        delta = event.delta
        if isinstance(delta, SdkTextDelta):
            block.text.append(delta.text)
            return [TextDelta(delta.text)] if delta.text else []
        if isinstance(delta, InputJSONDelta):
            block.json_parts.append(delta.partial_json)
        elif isinstance(delta, ThinkingDelta):
            block.text.append(delta.thinking)
        elif isinstance(delta, SignatureDelta):
            block.signature += delta.signature
        return []

    def _stop(self, index: int) -> list[DialogueEvent]:
        block = self.blocks.get(index)
        if block is None or block.kind != "tool_use":
            return []
        raw = "".join(block.json_parts)
        try:
            parsed = json.loads(raw) if raw.strip() else {}
        except json.JSONDecodeError:
            parsed = None
        if not isinstance(parsed, dict):
            # Decided at message_delta: truncation by max_tokens is a normal completion.
            self._unparseable.append(block.tool_name)
            return []
        block.arguments = cast(dict[str, JsonValue], parsed)
        return [ToolCallRequested(ToolCall(block.tool_id, block.tool_name, block.arguments))]

    def _finish(self) -> list[DialogueEvent]:
        stop = _STOP_REASONS.get(self.stop_reason or "", StopReason.OTHER)
        if self._unparseable and stop is not StopReason.MAX_TOKENS:
            raise ProviderError(
                PROVIDER,
                f"tool input for {self._unparseable[0]!r} is not a JSON object",
                retryable=True,
                provider_code="invalid_tool_input",
            )
        self.complete = True
        return [ResponseComplete(stop, Usage(self.input_tokens, self.output_tokens))]

    def ledger_entry(self) -> tuple[tuple[str, ...], _LedgerEntry] | None:
        """Native content of a completed tool-use turn, for replay in the next round."""
        if not self.complete or self._unreplayable or self._unparseable:
            return None
        content: list[ApiBlock] = []
        texts: list[str] = []
        uses: list[tuple[str, str, Mapping[str, Any]]] = []
        for index in sorted(self.blocks):
            b = self.blocks[index]
            if b.kind == "thinking":
                content.append(
                    {"type": "thinking", "thinking": "".join(b.text), "signature": b.signature}
                )
            elif b.kind == "redacted_thinking":
                content.append({"type": "redacted_thinking", "data": b.data})
            elif b.kind == "text":
                text = "".join(b.text)
                texts.append(text)
                if text.strip():
                    content.append({"type": "text", "text": text})
            elif b.kind == "tool_use" and b.arguments is not None:
                uses.append((b.tool_id, b.tool_name, b.arguments))
                content.append(
                    {"type": "tool_use", "id": b.tool_id, "name": b.tool_name, "input": b.arguments}
                )
        if not uses:
            return None
        ids = tuple(u[0] for u in uses)
        return ids, _LedgerEntry(_fingerprint("".join(texts), uses), tuple(content))


# --- the adapter ------------------------------------------------------------------------------


class AnthropicDialogueModel:
    """``relay.dialogue.protocols.DialogueModel`` backed by the Anthropic Messages API."""

    def __init__(
        self,
        settings: AnthropicSettings,
        *,
        client: AsyncAnthropic | None = None,
        first_event_timeout_s: float | None = None,
        retry: RetryPolicy | None = None,
        profiles: Mapping[DialoguePurpose, PurposeProfile] | None = None,
        rng: random.Random | None = None,
        ledger_capacity: int = 2048,
    ) -> None:
        if first_event_timeout_s is None:
            first_event_timeout_s = settings.first_event_timeout_s
        if settings.timeout_s <= 0 or first_event_timeout_s <= 0:
            raise ValueError("timeouts must be positive")
        self._settings = settings
        self._owns_client = client is None
        if client is None:
            key = settings.api_key.get_secret_value() if settings.api_key is not None else ""
            if not key:
                raise CapabilityUnavailable("dialogue", "missing RELAY_ANTHROPIC__API_KEY")
            client = AsyncAnthropic(
                api_key=key,
                max_retries=0,
                timeout=anthropic.Timeout(settings.timeout_s, connect=min(5.0, settings.timeout_s)),
            )
        self._client = client
        self._timeout_s = settings.timeout_s
        self._first_event_timeout_s = first_event_timeout_s
        self._retry = retry or RetryPolicy()
        self._profiles = {**DEFAULT_PROFILES, **(profiles or {})}
        self._rng = rng or random.Random()  # noqa: S311 - backoff jitter, not security
        self._ledger = _ReasoningLedger(ledger_capacity)

    @property
    def name(self) -> str:
        return PROVIDER

    def model_for(self, purpose: DialoguePurpose) -> str:
        s = self._settings
        return {
            DialoguePurpose.VOICE: s.voice_model,
            DialoguePurpose.TEXT: s.text_model,
            DialoguePurpose.CLASSIFY: s.classify_model,
            DialoguePurpose.SUMMARIZE: s.summarize_model,
        }[purpose]

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.close()

    def build_params(self, request: DialogueRequest) -> dict[str, Any]:
        """The Messages API request body (minus ``stream``) for ``request``."""
        if request.max_tokens <= 0:
            raise ValueError("max_tokens must be positive")
        params: dict[str, Any] = {
            "model": self.model_for(request.purpose),
            "max_tokens": request.max_tokens,
            "messages": build_api_messages(request.messages, self._ledger),
            # Automatic caching of the last cacheable block: in a tool loop the next round
            # re-reads the whole previous prefix from cache.
            "cache_control": dict(_EPHEMERAL),
        }
        if request.system:
            params["system"] = [
                {"type": "text", "text": request.system, "cache_control": dict(_EPHEMERAL)}
            ]
        if request.tools:
            params["tools"] = build_api_tools(request.tools)
        profile = self._profiles.get(request.purpose, PurposeProfile())
        if profile.effort is not None:
            params["output_config"] = {"effort": profile.effort}
        if profile.thinking is not None:
            params["thinking"] = dict(profile.thinking)
        # DialogueRequest.temperature is intentionally not forwarded: current models and API
        # versions reject sampling parameters.
        return params

    @contextlib.asynccontextmanager
    async def stream(self, request: DialogueRequest) -> AsyncIterator[AsyncIterator[DialogueEvent]]:
        run = _StreamRun(self, request, self.build_params(request))
        events = run.events()
        try:
            yield events
        finally:
            try:
                await events.aclose()
            finally:
                await run.close()

    # used by _StreamRun
    def _record_ledger(self, translator: _Translator) -> None:
        entry = translator.ledger_entry()
        if entry is not None:
            self._ledger.record(*entry)


class _StreamRun:
    def __init__(
        self, owner: AnthropicDialogueModel, request: DialogueRequest, params: dict[str, Any]
    ) -> None:
        self._owner = owner
        self._request = request
        self._params = params
        self._loop = asyncio.get_running_loop()
        self._deadline = self._loop.time() + owner._timeout_s
        self._sdk: AsyncStream[RawMessageStreamEvent] | None = None
        self._yielded = False

    def _log_extra(self, **fields: object) -> dict[str, object]:
        return {
            "purpose": self._request.purpose.value,
            "model": self._params["model"],
            # Prefixed so caller keys cannot collide with LogRecord attributes.
            **{f"meta_{k}": v for k, v in self._request.metadata.items()},
            **fields,
        }

    async def _open(self, first_deadline: float) -> None:
        client = self._owner._client
        try:
            async with asyncio.timeout_at(min(first_deadline, self._deadline)):
                self._sdk = await client.messages.create(**self._params, stream=True)
        except TimeoutError:
            raise ProviderTimeout(
                PROVIDER, "no response before the deadline", ambiguous=False
            ) from None

    async def _next(self, deadline: float) -> RawMessageStreamEvent:
        assert self._sdk is not None
        try:
            async with asyncio.timeout_at(min(deadline, self._deadline)):
                return await self._sdk.__anext__()
        except StopAsyncIteration:
            raise ProviderError(
                PROVIDER, "stream ended before message_stop", retryable=True
            ) from None
        except TimeoutError:
            what = "first event" if deadline < self._deadline else "stream completion"
            raise ProviderTimeout(
                PROVIDER, f"timed out waiting for {what}", ambiguous=False
            ) from None

    async def events(self) -> AsyncGenerator[DialogueEvent]:
        policy = self._owner._retry
        attempt = 0
        while True:
            attempt += 1
            translator = _Translator()
            first_deadline = self._loop.time() + self._owner._first_event_timeout_s
            try:
                await self._open(first_deadline)
                while True:
                    deadline = self._deadline if translator.started else first_deadline
                    raw = await self._next(deadline)
                    for event in translator.feed(raw):
                        self._yielded = True
                        yield event
                    if translator.complete:
                        self._owner._record_ledger(translator)
                        log.debug(
                            "dialogue stream complete",
                            extra=self._log_extra(
                                attempt=attempt,
                                stop_reason=translator.stop_reason,
                                input_tokens=translator.input_tokens,
                                output_tokens=translator.output_tokens,
                            ),
                        )
                        return
            except (anthropic.APIError, httpx2.HTTPError, ProviderError) as exc:
                await self.close()
                error, retry_after = _classify(exc)
                instruments.counter(names.M_PROVIDER_ERRORS).add(
                    1, {names.ATTR_PROVIDER: PROVIDER, names.ATTR_OUTCOME: error.code}
                )
                delay = self._retry_delay(error, retry_after, attempt, policy)
                log.warning(
                    "dialogue stream failed",
                    extra=self._log_extra(
                        attempt=attempt,
                        error_code=error.code,
                        provider_code=error.provider_code,
                        status=error.status,
                        after_output=self._yielded,
                        will_retry=delay is not None,
                    ),
                )
                if delay is None:
                    if error is exc:
                        raise
                    raise error from exc
                await asyncio.sleep(delay)

    def _retry_delay(
        self, error: ProviderError, retry_after: float | None, attempt: int, policy: RetryPolicy
    ) -> float | None:
        if self._yielded or not error.retryable or attempt >= policy.max_attempts:
            return None
        delay = policy.backoff(attempt, self._owner._rng)
        if retry_after is not None:
            delay = max(delay, retry_after)
        if self._loop.time() + delay >= self._deadline:
            return None
        return delay

    async def close(self) -> None:
        sdk, self._sdk = self._sdk, None
        if sdk is None:
            return
        closing = asyncio.ensure_future(sdk.close())
        try:
            # Shielded: a second cancellation of the consumer must not abandon the close.
            await asyncio.shield(closing)
        except asyncio.CancelledError:
            raise
        except Exception:  # the connection is being discarded either way
            log.debug("error while closing dialogue stream", exc_info=True)
