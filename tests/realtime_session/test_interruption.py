"""Barge-in, cancellation ordering, reconciliation, tool commit semantics and guidance."""

from __future__ import annotations

import logging

import pytest

from relay.dialogue.types import (
    Message,
    ResponseComplete,
    StopReason,
    TextPart,
    ToolCall,
    ToolCallRequested,
    ToolResultPart,
    ToolUsePart,
    Usage,
)
from relay.realtime.contracts import (
    EndpointReason,
    MarkConfig,
    SafetyTriggered,
    ToolFinished,
    ToolStarted,
)
from relay.realtime.session.marks import word_aligned_prefix
from relay.realtime.session.tools import tool_key
from tests.realtime_session.harness import (
    GAS_GUIDANCE,
    Call,
    gas_safety,
    make_config,
    make_context,
    read_only_tool,
    say,
    side_effect_tool,
)
from tests.testkit.realtime import ScriptedResponse, text_response, tool_response

LONG = (
    "Your request was received on Monday, and a plumber has been assigned to visit your "
    "unit between nine and noon tomorrow so please make sure someone is home to let them in."
)
INTERRUPTION_STEPS = [
    "barge_in.confirmed",
    "interrupt.llm_gated",
    "interrupt.tts_cancelled",
    "interrupt.pacer_flushed",
    "interrupt.cleared",
    "interrupt.response_settled",
    "interrupt.reconciled",
]


def _barge_in_call(**overrides: object) -> Call:
    kwargs: dict[str, object] = {
        "script": [
            *say(1.0, "Tell me about my request."),
            *say(4.0, "wait stop I need something else", duration=0.8),
        ],
        "responses": [
            text_response(LONG, per_token_s=0.1),
            text_response("Sure, what else do you need?"),
        ],
        "hangup_at_s": 9.0,
    }
    kwargs.update(overrides)
    return Call(**kwargs).run()  # type: ignore[arg-type]


def test_barge_in_cancels_in_order_and_clears_in_the_confirming_step(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="relay.realtime.session.controller")
    call = _barge_in_call()

    # Speech onset 4.0 s; "wait stop" (two content words) arrives at 4.267 s, before
    # min_speech_ms (280 ms) has elapsed, so the controller confirms on its own deadline at
    # 4.28 s -- and sends clear in that same step, without virtual time passing.
    (clear_at,) = call.clears()
    assert clear_at == pytest.approx(4.28)
    steps = [r.getMessage() for r in caplog.records if r.getMessage() in INTERRUPTION_STEPS]
    assert steps == INTERRUPTION_STEPS

    # No frame of the interrupted utterance (seq 1; the greeting is seq 0) after clear.
    assert call.media_after_clear(1) == []
    # The model stream and the TTS utterance were both cancelled at that instant.
    llm = call.model.streams[0]
    assert llm.cancelled
    assert llm.closed_at == pytest.approx(4.28)
    utterance = call.synth.utterances[1]
    assert utterance.cancelled_at == pytest.approx(4.28)
    assert call.metrics.values("relay.voice.barge_in_to_clear") == [0.0]

    _, interrupted, reply = call.assistant_turns()
    assert interrupted.interrupted
    assert interrupted.generated_text.startswith(interrupted.heard_text)
    assert interrupted.heard_text
    truth = call.synth.voiced_text(1, call.carrier.heard_ms(1))
    assert truth.startswith(interrupted.heard_text)
    assert not reply.interrupted

    # The caller's speech was already accumulating; it becomes the next turn.
    _, second = call.user_turns()
    assert second.text == "wait stop I need something else"
    assert second.reason is EndpointReason.PROVIDER
    second_request = call.model.requests[1]
    assert second_request.messages == (
        Message.user_text("Tell me about my request."),
        Message.assistant_text(interrupted.heard_text),
        Message.user_text("wait stop I need something else"),
    )
    assert call.report is not None
    assert call.report.interruptions == 1
    assert call.metrics.counts["relay.voice.barge_ins"] == 1


def test_reconciliation_equals_ground_truth_without_interruption() -> None:
    call = Call(
        script=say(1.0, "Tell me about my request."),
        responses=[text_response(LONG)],
        hangup_at_s=16.0,
    ).run()
    answer = call.assistant_turns()[1]
    assert answer.heard_text == answer.generated_text == LONG
    assert call.synth.voiced_text(1, call.carrier.heard_ms(1)) == LONG


def test_reconciliation_matches_ground_truth_to_the_word_with_dense_marks() -> None:
    call = _barge_in_call(
        config=make_config(marks=MarkConfig(min_interval_ms=0)),
        downlink_ms=5.0,
        uplink_ms=5.0,
    )
    interrupted = call.assistant_turns()[1]
    truth = call.synth.voiced_text(1, call.carrier.heard_ms(1))
    # With a mark at every word end and a 10 ms round trip, the heard prefix is every word
    # that finished playing more than one frame plus one round trip before clear.
    words_truth = word_aligned_prefix(truth, len(truth))
    assert words_truth.startswith(interrupted.heard_text)
    assert len(words_truth.split()) - len(interrupted.heard_text.split()) <= 1


def test_backchannel_is_ignored_and_never_committed() -> None:
    call = Call(
        script=[*say(1.0, "Tell me about my request."), *say(4.0, "uh huh", duration=0.4)],
        responses=[text_response(LONG)],
        hangup_at_s=16.0,
    ).run()
    assert call.clears() == []
    assert [u.text for u in call.user_turns()] == ["Tell me about my request."]
    assert not call.assistant_turns()[1].interrupted
    assert call.metrics.counts["relay.voice.backchannels_ignored"] == 1
    assert len(call.model.requests) == 1


def test_echo_of_our_own_audio_is_ignored() -> None:
    call = Call(
        script=[
            *say(1.0, "Tell me about my request."),
            *say(4.0, "a plumber has been assigned to visit", duration=0.8),
        ],
        responses=[text_response(LONG)],
        hangup_at_s=16.0,
    ).run()
    assert call.clears() == []
    assert [u.text for u in call.user_turns()] == ["Tell me about my request."]
    assert call.assistant_turns()[1].heard_text == LONG


def test_greeting_is_interruptible() -> None:
    greeting = (
        "Hello, you have reached the maintenance line for your building, how can I help you today?"
    )
    call = Call(
        context=make_context(greeting=greeting),
        script=say(1.0, "my sink is leaking badly", duration=0.8),
        responses=[text_response("I am sorry to hear that.")],
    ).run()
    assert len(call.clears()) == 1
    first = call.assistant_turns()[0]
    assert first.interrupted
    assert first.generated_text == greeting
    assert greeting.startswith(first.heard_text)
    assert first.heard_text != greeting
    assert call.synth.voiced_text(0, call.carrier.heard_ms(0)).startswith(first.heard_text)
    (user,) = call.user_turns()
    assert user.text == "my sink is leaking badly"


def test_side_effecting_tool_survives_barge_in() -> None:
    args = {"unit": "4B", "issue": "leak"}
    responses = [
        tool_response(
            "Okay, I am creating a work order for your leaking sink right now.",
            ToolCall("c1", "create_work_order", args),
            per_token_s=0.05,
        ),
        # After the interruption the model asks for the identical work order again.
        tool_response("", ToolCall("c2", "create_work_order", args)),
        text_response("It is work order WO-17."),
    ]
    call = Call(
        script=[
            *say(1.0, "Please report my leaking sink."),
            *say(3.5, "no wait it is the bathroom sink", duration=0.8),
        ],
        responses=responses,
        tools=[side_effect_tool(duration_s=2.0)],
        hangup_at_s=12.0,
    ).run()

    key = tool_key("create_work_order", "conv-1", args)
    # The interrupted call ran to completion. The re-ask came after its result was delivered,
    # so it went to the executor again: whether it repeats the effect is the executor's
    # decision, keyed by the effect's target (a reported issue is not reported twice).
    first, again = call.executor.executions_for_key(key)
    assert not first.cancelled
    assert first.ctx.idempotency_key == key
    assert again.started_at >= first.finished_at  # type: ignore[operator]
    execution = first
    assert len(call.clears()) == 1
    interrupted = call.assistant_turns()[1]
    assert interrupted.interrupted

    finished = call.observer.of_type(ToolFinished)
    assert [(f.call.call_id, f.cancelled) for f in finished] == [("c1", False), ("c2", False)]
    assert all(
        f.result is not None and f.result.content == "Work order WO-17 created." for f in finished
    )
    started = call.observer.of_type(ToolStarted)
    assert [s.idempotency_key for s in started] == [key, key]

    # The caller's next turn committed while the tool was still running; the request waited
    # for the shielded result and leads the user message with it.
    second = call.model.requests[1]
    assistant, user = second.messages[1], second.messages[2]
    assert assistant.parts == (
        TextPart(interrupted.heard_text),
        ToolUsePart("c1", "create_work_order", args),
    )
    assert user.parts == (
        ToolResultPart("c1", "Work order WO-17 created."),
        TextPart("no wait it is the bathroom sink"),
    )
    assert call.model.streams[1].opened_at >= execution.finished_at  # type: ignore[operator]
    third = call.model.requests[2]
    assert third.messages[-1].parts == (ToolResultPart("c2", "Work order WO-17 created."),)


def test_identical_side_effecting_calls_in_flight_run_once() -> None:
    """The model asks for the same effect twice while the first is still running: one
    execution, both calls get its result."""
    args = {"unit": "4B", "issue": "leak"}
    twice = ScriptedResponse(
        (
            (0.25, ToolCallRequested(ToolCall("c1", "create_work_order", args))),
            (0.02, ToolCallRequested(ToolCall("c2", "create_work_order", args))),
            (0.02, ResponseComplete(StopReason.TOOL_USE, Usage(10, 5))),
        )
    )
    call = Call(
        script=[*say(1.0, "Please report my leaking sink.")],
        responses=[twice, text_response("It is work order WO-17.")],
        tools=[side_effect_tool(duration_s=2.0)],
        hangup_at_s=10.0,
    ).run()
    key = tool_key("create_work_order", "conv-1", args)
    assert len(call.executor.executions_for_key(key)) == 1
    finished = call.observer.of_type(ToolFinished)
    assert sorted(f.call.call_id for f in finished) == ["c1", "c2"]
    assert all(f.result is not None and "WO-17" in f.result.content for f in finished)


def test_read_only_tool_is_cancelled_and_removed_from_history() -> None:
    call = Call(
        script=[
            *say(1.0, "Which unit am I in?"),
            *say(2.5, "actually never mind that question", duration=0.8),
        ],
        responses=[
            tool_response("", ToolCall("r1", "lookup_unit", {})),
            text_response("No problem."),
        ],
        tools=[read_only_tool(duration_s=3.0)],
    ).run()
    (execution,) = call.executor.executions
    assert execution.cancelled
    (finished,) = call.observer.of_type(ToolFinished)
    assert (finished.call.call_id, finished.result, finished.cancelled) == ("r1", None, True)
    assert call.clears() == []  # interrupted while thinking: nothing was playing
    second = call.model.requests[1]
    assert second.messages == (
        Message.user_text("Which unit am I in? actually never mind that question"),
    )


def test_emergency_guidance_is_spoken_verbatim_first_and_cannot_be_interrupted() -> None:
    call = Call(
        context=make_context(guidance={"gas": GAS_GUIDANCE}),
        safety=gas_safety,
        script=[
            *say(1.0, "I smell gas in the kitchen."),
            *say(3.0, "hello are you still there", duration=0.8),
            *say(14.0, "the gas smell is getting stronger"),
        ],
        responses=[
            text_response("Are you somewhere safe now?"),
            text_response("I can hear you."),
            text_response("Please stay outside."),
        ],
        hangup_at_s=20.0,
    ).run()
    safety = call.observer.of_type(SafetyTriggered)
    assert [s.guidance_spoken for s in safety] == [True, False]
    guidance_utterance = call.synth.utterances[1]
    assert guidance_utterance.text == GAS_GUIDANCE.text
    # Guidance is synthesized before the model is called at all.
    assert guidance_utterance.started_at <= call.model.streams[0].opened_at
    safety_at = next(at for at, e in call.observer.events if isinstance(e, SafetyTriggered))
    assert safety_at <= call.model.streams[0].opened_at
    assert GAS_GUIDANCE.text in call.model.requests[0].system
    # The caller talked over the guidance: no clear, the guidance was heard in full, and the
    # caller's words became the next turn after the agent finished.
    assert call.clears() == []
    first_answer = call.assistant_turns()[1]
    assert first_answer.heard_text == f"{GAS_GUIDANCE.text} Are you somewhere safe now?"
    assert [u.text for u in call.user_turns()][1] == "hello are you still there"
    history = call.model.requests[1].messages
    assert history[1] == Message.assistant_text(first_answer.heard_text)
    # Guidance is spoken once per call.
    assert [u.text for u in call.synth.utterances].count(GAS_GUIDANCE.text) == 1


def test_emergency_without_guidance_still_reports() -> None:
    call = Call(
        safety=gas_safety,
        script=say(1.0, "I smell gas."),
        responses=[text_response("Please leave the building.")],
    ).run()
    (safety,) = call.observer.of_type(SafetyTriggered)
    assert not safety.guidance_spoken
    assert safety.assessment.guidance_key == "gas"
