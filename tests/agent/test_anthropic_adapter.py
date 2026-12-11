"""Contract tests for the Anthropic adapter.

The HTTP layer is an ``httpx2.MockTransport`` behind a real ``AsyncAnthropic`` client. SSE
bodies are fixtures built from the event sequences documented on the Messages streaming page
(``message_start`` / ``content_block_*`` / ``message_delta`` / ``message_stop``, ``ping``,
``input_json_delta`` fragments, and the in-stream ``error`` event with ``overloaded_error``).
"""

from __future__ import annotations

import asyncio
import json
import random
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from typing import Any

import httpx2
import pytest
from anthropic import AsyncAnthropic
from pydantic import SecretStr

from relay.config.settings import AnthropicSettings
from relay.dialogue.anthropic import AnthropicDialogueModel, RetryPolicy, build_api_messages
from relay.dialogue.protocols import DialogueModel
from relay.dialogue.types import (
    DialogueEvent,
    DialoguePurpose,
    DialogueRequest,
    HistoryInvalid,
    Message,
    ResponseComplete,
    StopReason,
    TextDelta,
    TextPart,
    ToolCall,
    ToolCallRequested,
    ToolEffect,
    ToolResultPart,
    ToolSpec,
    ToolUsePart,
)
from relay.domain.errors import CapabilityUnavailable, ProviderError, ProviderTimeout, RateLimited

# --- SSE fixtures (documented shapes) ----------------------------------------------------------


def sse(event: dict[str, Any]) -> bytes:
    return f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode()


def message_start(input_tokens: int = 25, cache_read: int = 0) -> dict[str, Any]:
    return {
        "type": "message_start",
        "message": {
            "id": "msg_test",
            "type": "message",
            "role": "assistant",
            "content": [],
            "model": "claude-haiku-5-5",
            "stop_reason": None,
            "stop_sequence": None,
            "usage": {
                "input_tokens": input_tokens,
                "output_tokens": 1,
                "cache_read_input_tokens": cache_read,
            },
        },
    }


def text_block(index: int, chunks: Sequence[str]) -> list[dict[str, Any]]:
    return [
        {
            "type": "content_block_start",
            "index": index,
            "content_block": {"type": "text", "text": ""},
        },
        {"type": "ping"},
        *(
            {
                "type": "content_block_delta",
                "index": index,
                "delta": {"type": "text_delta", "text": c},
            }
            for c in chunks
        ),
        {"type": "content_block_stop", "index": index},
    ]


def tool_block(
    index: int, tool_id: str, name: str, fragments: Sequence[str]
) -> list[dict[str, Any]]:
    return [
        {
            "type": "content_block_start",
            "index": index,
            "content_block": {"type": "tool_use", "id": tool_id, "name": name, "input": {}},
        },
        *(
            {
                "type": "content_block_delta",
                "index": index,
                "delta": {"type": "input_json_delta", "partial_json": f},
            }
            for f in fragments
        ),
        {"type": "content_block_stop", "index": index},
    ]


def thinking_block(index: int, signature: str) -> list[dict[str, Any]]:
    return [
        {
            "type": "content_block_start",
            "index": index,
            "content_block": {"type": "thinking", "thinking": "", "signature": ""},
        },
        {
            "type": "content_block_delta",
            "index": index,
            "delta": {"type": "thinking_delta", "thinking": ""},
        },
        {
            "type": "content_block_delta",
            "index": index,
            "delta": {"type": "signature_delta", "signature": signature},
        },
        {"type": "content_block_stop", "index": index},
    ]


def finish(stop_reason: str, output_tokens: int = 15) -> list[dict[str, Any]]:
    return [
        {
            "type": "message_delta",
            "delta": {"stop_reason": stop_reason, "stop_sequence": None},
            "usage": {"output_tokens": output_tokens},
        },
        {"type": "message_stop"},
    ]


OVERLOADED = {"type": "error", "error": {"type": "overloaded_error", "message": "Overloaded"}}


# --- transport --------------------------------------------------------------------------------


class ScriptedBody(httpx2.AsyncByteStream):
    """SSE body that can stall (``hang``) after its chunks and records whether it was closed."""

    def __init__(self, chunks: Sequence[bytes], *, hang: bool = False) -> None:
        self._chunks = list(chunks)
        self._hang = hang
        self.closed = False
        self.delivered = 0

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self._chunks:
            self.delivered += 1
            yield chunk
        if self._hang:
            await asyncio.Event().wait()

    async def aclose(self) -> None:
        self.closed = True


@dataclass
class Reply:
    status: int = 200
    events: Sequence[dict[str, Any]] = ()
    raw: Sequence[bytes] = ()
    headers: dict[str, str] = field(default_factory=dict)
    json_body: dict[str, Any] | None = None
    hang: bool = False


class FakeAnthropicServer:
    def __init__(self, replies: Sequence[Reply]) -> None:
        self._replies = list(replies)
        self.requests: list[dict[str, Any]] = []
        self.bodies: list[ScriptedBody] = []

    async def __call__(self, request: httpx2.Request) -> httpx2.Response:
        assert request.url.path == "/v1/messages"
        self.requests.append(json.loads(await request.aread()))
        reply = self._replies.pop(0)
        if reply.json_body is not None:
            return httpx2.Response(reply.status, headers=reply.headers, json=reply.json_body)
        body = ScriptedBody([*(sse(e) for e in reply.events), *reply.raw], hang=reply.hang)
        self.bodies.append(body)
        headers = {"content-type": "text/event-stream", **reply.headers}
        return httpx2.Response(reply.status, headers=headers, stream=body)


SETTINGS = AnthropicSettings(
    api_key=SecretStr("test-key"),
    voice_model="voice-model-id",
    text_model="text-model-id",
    classify_model="classify-model-id",
    summarize_model="summarize-model-id",
    timeout_s=5.0,
)

FAST_RETRY = RetryPolicy(max_attempts=3, base_delay_s=0.001, max_delay_s=0.002)


def make_model(
    server: FakeAnthropicServer,
    *,
    settings: AnthropicSettings = SETTINGS,
    first_event_timeout_s: float = 2.0,
    retry: RetryPolicy = FAST_RETRY,
) -> AnthropicDialogueModel:
    client = AsyncAnthropic(
        api_key="test-key",
        max_retries=0,
        http_client=httpx2.AsyncClient(transport=httpx2.MockTransport(server)),
    )
    return AnthropicDialogueModel(
        settings,
        client=client,
        first_event_timeout_s=first_event_timeout_s,
        retry=retry,
        rng=random.Random(7),
    )


REPORT_TOOL = ToolSpec(
    name="report_issue",
    description="Create a maintenance request.",
    input_schema={
        "type": "object",
        "properties": {"description": {"type": "string"}},
        "required": ["description"],
    },
    effect=ToolEffect.SIDE_EFFECTING,
)
STATUS_TOOL = ToolSpec(
    name="get_request_status",
    description="Status of a request.",
    input_schema={"type": "object", "properties": {"request_id": {"type": "string"}}},
    effect=ToolEffect.READ_ONLY,
)


def request(
    *,
    purpose: DialoguePurpose = DialoguePurpose.TEXT,
    messages: tuple[Message, ...] = (Message.user_text("My sink is leaking."),),
    tools: tuple[ToolSpec, ...] = (),
) -> DialogueRequest:
    return DialogueRequest(
        purpose=purpose,
        system="You are a maintenance assistant.",
        messages=messages,
        tools=tools,
        max_tokens=512,
        temperature=0.2,
        metadata={"conversation_id": "c-1", "name": "collides-with-logrecord"},
    )


async def collect(model: DialogueModel, req: DialogueRequest) -> list[DialogueEvent]:
    async with model.stream(req) as events:
        return [e async for e in events]


async def drain(model: DialogueModel, req: DialogueRequest, into: list[DialogueEvent]) -> None:
    """Like ``collect``, but keeps what arrived before an error."""
    async with model.stream(req) as events:
        async for event in events:
            into.append(event)


# --- tests --------------------------------------------------------------------------------------


def test_satisfies_dialogue_model_protocol() -> None:
    model: DialogueModel = make_model(FakeAnthropicServer([]))
    assert model.name == "anthropic"


def test_missing_api_key_is_capability_unavailable() -> None:
    with pytest.raises(CapabilityUnavailable) as info:
        AnthropicDialogueModel(AnthropicSettings())
    assert "RELAY_ANTHROPIC__API_KEY" in str(info.value)
    with pytest.raises(CapabilityUnavailable):
        AnthropicDialogueModel(AnthropicSettings(api_key=SecretStr("")))


async def test_text_only_stream() -> None:
    server = FakeAnthropicServer(
        [Reply(events=[message_start(), *text_block(0, ["Hello", "!"]), *finish("end_turn")])]
    )
    events = await collect(make_model(server), request())
    assert events == [
        TextDelta("Hello"),
        TextDelta("!"),
        ResponseComplete(StopReason.END_TURN, usage=events[-1].usage),  # type: ignore[union-attr]
    ]
    final = events[-1]
    assert isinstance(final, ResponseComplete)
    assert (final.usage.input_tokens, final.usage.output_tokens) == (25, 15)
    assert server.bodies[0].closed


async def test_request_shape_caching_and_model_selection() -> None:
    server = FakeAnthropicServer(
        [Reply(events=[message_start(), *text_block(0, ["ok"]), *finish("end_turn")])]
    )
    history = (
        Message.user_text("Is my request scheduled?"),
        Message(
            "assistant",
            (
                TextPart("Let me check."),
                ToolUsePart("toolu_1", "get_request_status", {"request_id": "r1"}),
            ),
        ),
        Message("user", (ToolResultPart("toolu_1", "Not found.", is_error=True),)),
    )
    await collect(
        make_model(server),
        request(purpose=DialoguePurpose.VOICE, messages=history, tools=(STATUS_TOOL, REPORT_TOOL)),
    )
    body = server.requests[0]
    assert body["model"] == "voice-model-id"
    assert body["stream"] is True
    assert body["max_tokens"] == 512
    assert body["system"] == [
        {
            "type": "text",
            "text": "You are a maintenance assistant.",
            "cache_control": {"type": "ephemeral"},
        }
    ]
    assert [t["name"] for t in body["tools"]] == ["get_request_status", "report_issue"]
    assert "cache_control" not in body["tools"][0]
    assert body["tools"][1]["cache_control"] == {"type": "ephemeral"}
    assert body["tools"][1]["input_schema"]["required"] == ["description"]
    assert body["cache_control"] == {"type": "ephemeral"}
    assert body["output_config"] == {"effort": "low"}
    assert "temperature" not in body
    assert "metadata" not in body  # correlation ids are never sent as content
    assert body["messages"] == [
        {"role": "user", "content": [{"type": "text", "text": "Is my request scheduled?"}]},
        {
            "role": "assistant",
            "content": [
                {"type": "text", "text": "Let me check."},
                {
                    "type": "tool_use",
                    "id": "toolu_1",
                    "name": "get_request_status",
                    "input": {"request_id": "r1"},
                },
            ],
        },
        {
            "role": "user",
            "content": [
                {
                    "type": "tool_result",
                    "tool_use_id": "toolu_1",
                    "content": "Not found.",
                    "is_error": True,
                }
            ],
        },
    ]


@pytest.mark.parametrize(
    ("purpose", "model_id"),
    [
        (DialoguePurpose.TEXT, "text-model-id"),
        (DialoguePurpose.CLASSIFY, "classify-model-id"),
        (DialoguePurpose.SUMMARIZE, "summarize-model-id"),
    ],
)
def test_model_per_purpose(purpose: DialoguePurpose, model_id: str) -> None:
    model = make_model(FakeAnthropicServer([]))
    assert model.build_params(request(purpose=purpose))["model"] == model_id


def test_invalid_history_is_rejected_before_any_request() -> None:
    bad = (Message.user_text("a"), Message.user_text("b"))
    with pytest.raises(HistoryInvalid):
        build_api_messages(bad)


async def test_text_then_tool_use_with_split_input_json() -> None:
    fragments = ["", '{"descr', 'iption": "Kitchen sink ', 'leaks under the cabinet"}']
    server = FakeAnthropicServer(
        [
            Reply(
                events=[
                    message_start(),
                    *text_block(0, ["I'll report ", "that now."]),
                    *tool_block(1, "toolu_01", "report_issue", fragments),
                    *finish("tool_use", 89),
                ]
            )
        ]
    )
    events = await collect(make_model(server), request(tools=(REPORT_TOOL,)))
    assert events[:2] == [TextDelta("I'll report "), TextDelta("that now.")]
    assert events[2] == ToolCallRequested(
        ToolCall(
            "toolu_01", "report_issue", {"description": "Kitchen sink leaks under the cabinet"}
        )
    )
    assert isinstance(events[3], ResponseComplete)
    assert events[3].stop_reason is StopReason.TOOL_USE
    assert len(events) == 4


async def test_tool_use_with_empty_input_is_an_empty_object() -> None:
    server = FakeAnthropicServer(
        [
            Reply(
                events=[
                    message_start(),
                    *tool_block(0, "toolu_9", "lookup", []),
                    *finish("tool_use"),
                ]
            )
        ]
    )
    events = await collect(make_model(server), request())
    assert events[0] == ToolCallRequested(ToolCall("toolu_9", "lookup", {}))


async def test_invalid_tool_json_after_text_is_a_provider_error_without_retry() -> None:
    server = FakeAnthropicServer(
        [
            Reply(
                events=[
                    message_start(),
                    *text_block(0, ["Reporting."]),
                    *tool_block(1, "toolu_2", "report_issue", ['{"description": ', "oops"]),
                    *finish("tool_use"),
                ]
            )
        ]
    )
    received: list[DialogueEvent] = []
    with pytest.raises(ProviderError) as info:
        await drain(make_model(server), request(), received)
    assert info.value.provider_code == "invalid_tool_input"
    assert info.value.ambiguous is False
    assert received == [TextDelta("Reporting.")]
    assert len(server.requests) == 1


async def test_invalid_tool_json_before_any_output_is_retried() -> None:
    bad = Reply(
        events=[
            message_start(),
            *tool_block(0, "toolu_3", "report_issue", ["[1, 2"]),
            *finish("tool_use"),
        ]
    )
    good = Reply(
        events=[
            message_start(),
            *tool_block(0, "toolu_4", "report_issue", ['{"description": "leak"}']),
            *finish("tool_use"),
        ]
    )
    server = FakeAnthropicServer([bad, good])
    events = await collect(make_model(server), request())
    assert events[0] == ToolCallRequested(
        ToolCall("toolu_4", "report_issue", {"description": "leak"})
    )
    assert len(server.requests) == 2


async def test_tool_input_truncated_by_max_tokens_completes_without_the_call() -> None:
    server = FakeAnthropicServer(
        [
            Reply(
                events=[
                    message_start(),
                    *text_block(0, ["Okay."]),
                    *tool_block(1, "toolu_5", "report_issue", ['{"description": "Kitch']),
                    *finish("max_tokens"),
                ]
            )
        ]
    )
    events = await collect(make_model(server), request())
    assert events[0] == TextDelta("Okay.")
    assert isinstance(events[1], ResponseComplete)
    assert events[1].stop_reason is StopReason.MAX_TOKENS
    assert len(events) == 2


async def test_529_before_first_event_is_retried() -> None:
    server = FakeAnthropicServer(
        [
            Reply(status=529, json_body=OVERLOADED),
            Reply(events=[message_start(), *text_block(0, ["Hi"]), *finish("end_turn")]),
        ]
    )
    events = await collect(make_model(server), request())
    assert events[0] == TextDelta("Hi")
    assert len(server.requests) == 2
    assert server.requests[0] == server.requests[1]  # the identical request is re-sent


async def test_in_stream_overloaded_error_before_output_is_retried() -> None:
    server = FakeAnthropicServer(
        [
            Reply(events=[message_start(), OVERLOADED]),
            Reply(events=[message_start(), *text_block(0, ["Hi"]), *finish("end_turn")]),
        ]
    )
    events = await collect(make_model(server), request())
    assert events[0] == TextDelta("Hi")
    assert len(server.requests) == 2
    assert server.bodies[0].closed


async def test_error_after_first_event_is_not_retried() -> None:
    server = FakeAnthropicServer(
        [
            Reply(
                events=[
                    message_start(),
                    {
                        "type": "content_block_start",
                        "index": 0,
                        "content_block": {"type": "text", "text": ""},
                    },
                    {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "text_delta", "text": "The "},
                    },
                    OVERLOADED,
                ]
            ),
            Reply(events=[message_start(), *text_block(0, ["never sent"]), *finish("end_turn")]),
        ]
    )
    received: list[DialogueEvent] = []
    with pytest.raises(ProviderError) as info:
        await drain(make_model(server), request(), received)
    assert received == [TextDelta("The ")]
    assert info.value.ambiguous is False
    assert info.value.retryable is True  # the condition is transient; the caller decides
    assert info.value.provider_code == "overloaded_error"
    assert len(server.requests) == 1
    assert server.bodies[0].closed


async def test_retries_stop_after_max_attempts() -> None:
    server = FakeAnthropicServer([Reply(status=529, json_body=OVERLOADED) for _ in range(3)])
    with pytest.raises(ProviderError) as info:
        await collect(make_model(server), request())
    assert info.value.status == 529
    assert len(server.requests) == 3


async def test_non_retryable_status_fails_immediately() -> None:
    body = {"type": "error", "error": {"type": "invalid_request_error", "message": "bad"}}
    server = FakeAnthropicServer([Reply(status=400, json_body=body)])
    with pytest.raises(ProviderError) as info:
        await collect(make_model(server), request())
    assert info.value.retryable is False
    assert info.value.provider_code == "invalid_request_error"
    assert len(server.requests) == 1


async def test_rate_limit_honours_retry_after() -> None:
    limited = {"type": "error", "error": {"type": "rate_limit_error", "message": "slow down"}}
    server = FakeAnthropicServer(
        [
            Reply(status=429, json_body=limited, headers={"retry-after": "0.2"}),
            Reply(events=[message_start(), *text_block(0, ["ok"]), *finish("end_turn")]),
        ]
    )
    loop = asyncio.get_running_loop()
    started = loop.time()
    await collect(make_model(server), request())
    assert loop.time() - started >= 0.2
    assert len(server.requests) == 2


async def test_retry_after_beyond_the_deadline_gives_up() -> None:
    limited = {"type": "error", "error": {"type": "rate_limit_error", "message": "slow down"}}
    server = FakeAnthropicServer(
        [Reply(status=429, json_body=limited, headers={"retry-after": "60"})]
    )
    with pytest.raises(RateLimited) as info:
        await collect(make_model(server), request())
    assert info.value.retry_after_s == 60.0
    assert len(server.requests) == 1


async def test_x_should_retry_false_is_respected() -> None:
    server = FakeAnthropicServer(
        [Reply(status=500, json_body=OVERLOADED, headers={"x-should-retry": "false"})]
    )
    with pytest.raises(ProviderError):
        await collect(make_model(server), request())
    assert len(server.requests) == 1


async def test_first_event_deadline_times_out_each_attempt() -> None:
    server = FakeAnthropicServer([Reply(events=[], hang=True), Reply(events=[], hang=True)])
    model = make_model(
        server,
        first_event_timeout_s=0.05,
        retry=RetryPolicy(max_attempts=2, base_delay_s=0.0, max_delay_s=0.0),
    )
    with pytest.raises(ProviderTimeout) as info:
        await collect(model, request())
    assert info.value.ambiguous is False
    assert len(server.requests) == 2
    assert all(b.closed for b in server.bodies)


async def test_overall_deadline_bounds_a_stalled_stream_after_output() -> None:
    settings = SETTINGS.model_copy(update={"timeout_s": 0.2})
    server = FakeAnthropicServer(
        [
            Reply(
                events=[
                    message_start(),
                    {
                        "type": "content_block_start",
                        "index": 0,
                        "content_block": {"type": "text", "text": ""},
                    },
                    {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "text_delta", "text": "Hold"},
                    },
                ],
                hang=True,
            )
        ]
    )
    received: list[DialogueEvent] = []
    model = make_model(server, settings=settings, first_event_timeout_s=0.1)
    with pytest.raises(ProviderTimeout):
        await drain(model, request(), received)
    assert received == [TextDelta("Hold")]
    assert server.bodies[0].closed


async def test_stream_ending_without_message_stop_is_an_error() -> None:
    server = FakeAnthropicServer(
        [
            Reply(events=[message_start(), *text_block(0, ["partial"])]),
        ]
    )
    with pytest.raises(ProviderError, match="message_stop"):
        await collect(make_model(server, retry=RetryPolicy(max_attempts=1)), request())


async def test_cancellation_closes_the_http_stream() -> None:
    server = FakeAnthropicServer(
        [
            Reply(
                events=[
                    message_start(),
                    {
                        "type": "content_block_start",
                        "index": 0,
                        "content_block": {"type": "text", "text": ""},
                    },
                    {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "text_delta", "text": "Okay"},
                    },
                ],
                hang=True,
            )
        ]
    )
    model = make_model(server)
    first = asyncio.Event()

    async def consume() -> None:
        async with model.stream(request()) as events:
            async for _ in events:
                first.set()

    task = asyncio.create_task(consume())
    await asyncio.wait_for(first.wait(), 2)
    assert not server.bodies[0].closed
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert server.bodies[0].closed


async def test_leaving_the_block_early_closes_the_http_stream() -> None:
    server = FakeAnthropicServer(
        [Reply(events=[message_start(), *text_block(0, ["a", "b", "c"])], hang=True)]
    )
    async with make_model(server).stream(request()) as events:
        async for event in events:
            assert event == TextDelta("a")
            break
    assert server.bodies[0].closed


async def test_reasoning_blocks_are_replayed_within_the_tool_loop() -> None:
    call_args = '{"description": "leak"}'
    server = FakeAnthropicServer(
        [
            Reply(
                events=[
                    message_start(),
                    *thinking_block(0, "sig-abc"),
                    *text_block(1, ["Reporting."]),
                    *tool_block(2, "toolu_7", "report_issue", [call_args]),
                    *finish("tool_use"),
                ]
            ),
            Reply(events=[message_start(), *text_block(0, ["Done."]), *finish("end_turn")]),
            Reply(events=[message_start(), *text_block(0, ["Done."]), *finish("end_turn")]),
        ]
    )
    model = make_model(server)
    user = Message.user_text("Sink leaks")
    await collect(model, request(messages=(user,), tools=(REPORT_TOOL,)))
    assistant = Message(
        "assistant",
        (TextPart("Reporting."), ToolUsePart("toolu_7", "report_issue", {"description": "leak"})),
    )
    result = Message("user", (ToolResultPart("toolu_7", "Recorded."),))
    await collect(model, request(messages=(user, assistant, result), tools=(REPORT_TOOL,)))
    replayed = server.requests[1]["messages"][1]["content"]
    assert replayed[0] == {"type": "thinking", "thinking": "", "signature": "sig-abc"}
    assert [b["type"] for b in replayed] == ["thinking", "text", "tool_use"]

    # Once the resident speaks again the earlier loop is closed: no reasoning is replayed.
    later = (user, assistant, result, Message.assistant_text("Done."), Message.user_text("Thanks"))
    await collect(model, request(messages=later, tools=(REPORT_TOOL,)))
    sent = server.requests[2]["messages"]
    assert all(b["type"] != "thinking" for m in sent for b in m["content"])


async def test_edited_assistant_turn_is_sent_without_reasoning() -> None:
    server = FakeAnthropicServer(
        [
            Reply(
                events=[
                    message_start(),
                    *thinking_block(0, "sig-x"),
                    *text_block(1, ["I will report the leak now."]),
                    *tool_block(2, "toolu_8", "report_issue", ['{"description": "leak"}']),
                    *finish("tool_use"),
                ]
            ),
            Reply(events=[message_start(), *text_block(0, ["ok"]), *finish("end_turn")]),
        ]
    )
    model = make_model(server)
    user = Message.user_text("Sink leaks")
    await collect(model, request(messages=(user,)))
    # The voice engine truncated the spoken preamble to what the caller heard.
    heard = Message(
        "assistant",
        (TextPart("I will"), ToolUsePart("toolu_8", "report_issue", {"description": "leak"})),
    )
    result = Message("user", (ToolResultPart("toolu_8", "Recorded."),))
    await collect(model, request(messages=(user, heard, result)))
    content = server.requests[1]["messages"][1]["content"]
    assert [b["type"] for b in content] == ["text", "tool_use"]


async def test_refusal_maps_to_stop_reason() -> None:
    server = FakeAnthropicServer([Reply(events=[message_start(), *finish("refusal")])])
    events = await collect(make_model(server), request())
    assert events == [ResponseComplete(StopReason.REFUSAL, events[0].usage)]  # type: ignore[union-attr]
