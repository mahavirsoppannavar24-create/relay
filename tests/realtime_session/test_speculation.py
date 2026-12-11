"""Speculative generation on stable interim transcripts."""

from __future__ import annotations

import pytest

from relay.dialogue.types import DialogueRequest, Message, ToolCall
from relay.realtime.contracts import (
    EndpointingConfig,
    SpeculationConfig,
    TurnLatency,
)
from relay.realtime.protocols import RecognitionEvent, SpeechStarted, TranscriptUpdate
from tests.realtime_session.harness import Call, make_config, say, side_effect_tool
from tests.testkit.realtime import ScriptedResponse, text_response, tool_response

SPECULATIVE = make_config(
    speculation=SpeculationConfig(enabled=True, stable_ms=250),
    endpointing=EndpointingConfig(mode="silence"),
)


def test_matching_speculation_is_adopted() -> None:
    # Final text at 1.6 s; stable for 250 ms -> speculative request at 1.85 s; silence
    # endpoint (complete sentence) at 2.05 s; normalised texts match -> adopted.
    call = Call(
        script=say(1.0, "My kitchen sink is leaking.", end_of_turn=False),
        responses=[text_response("Which unit are you in?")],
        config=SPECULATIVE,
    ).run()
    (stream,) = call.model.streams
    assert stream.opened_at == pytest.approx(1.85)
    assert stream.completed
    (latency,) = call.observer.of_type(TurnLatency)
    assert latency.speculative_hit
    # First token at 1.85 + 0.25 s, i.e. 50 ms after the endpoint.
    assert latency.endpoint_to_first_token_ms == pytest.approx(50.0)
    assert call.assistant_turns()[-1].heard_text == "Which unit are you in?"


def test_normalisation_ignores_case_and_punctuation() -> None:
    script: list[tuple[float, RecognitionEvent]] = [
        (1.0, SpeechStarted(1000)),
        (1.2, TranscriptUpdate("my kitchen sink is leaking", 0, 1000, 1200, 0.8)),
        # Punctuation and case change only after speculation started (1.45 s).
        (1.7, TranscriptUpdate("My kitchen sink is leaking.", 27, 1000, 1700, 0.9)),
    ]
    call = Call(script=script, responses=[text_response("Which unit?")], config=SPECULATIVE).run()
    assert len(call.model.streams) == 1
    assert call.observer.of_type(TurnLatency)[0].speculative_hit
    # History records what was committed, not the interim used for the request.
    assert call.user_turns()[0].text == "My kitchen sink is leaking."


def test_revised_transcript_aborts_speculation() -> None:
    script: list[tuple[float, RecognitionEvent]] = [
        (1.0, SpeechStarted(1000)),
        (1.2, TranscriptUpdate("my kitchen", 0, 1000, 1200, 0.8)),
        (1.8, TranscriptUpdate("my kitchen sink is leaking.", 27, 1000, 1800, 0.9)),
    ]
    call = Call(
        script=script,
        responses=[
            text_response("an answer that is still streaming when revised", per_token_s=0.1),
            text_response("Which unit?"),
        ],
        config=SPECULATIVE,
    ).run()
    first, second = call.model.streams
    assert first.opened_at == pytest.approx(1.45)
    assert first.cancelled
    assert first.closed_at == pytest.approx(1.8)
    # The revised text is stable from 1.8 s, so a fresh speculation starts at 2.05 s on it
    # and is adopted at the 2.25 s endpoint.
    assert second.opened_at == pytest.approx(2.05)
    assert second.request.messages == (Message.user_text("my kitchen sink is leaking."),)
    assert call.observer.of_type(TurnLatency)[0].speculative_hit
    assert call.assistant_turns()[-1].heard_text == "Which unit?"


def test_tool_request_stops_speculation_and_nothing_executes_before_commit() -> None:
    call_args = {"unit": "4B"}

    def responses(request: DialogueRequest, index: int) -> ScriptedResponse:
        if index < 2:
            # The speculative request (index 0) asks for the tool at 1.95 s, before the
            # 2.05 s endpoint.
            call = ToolCall(f"c{index}", "create_work_order", call_args)
            return tool_response("", call, first_token_s=0.1)
        return text_response("Done, it is logged.")

    call = Call(
        script=say(1.0, "Please log my leaking sink.", end_of_turn=False),
        responses=responses,
        tools=[side_effect_tool(duration_s=0.5)],
        config=SPECULATIVE,
    ).run()
    speculative, real, final = call.model.streams
    assert speculative.cancelled  # stopped at the tool request, never adopted
    assert speculative.closed_at == pytest.approx(1.95)
    commit_at = 2.05
    (execution,) = call.executor.executions
    assert execution.started_at >= commit_at
    assert execution.call.call_id == "c1"
    assert real.opened_at == pytest.approx(commit_at)
    assert final.completed
    assert not call.observer.of_type(TurnLatency)[0].speculative_hit
