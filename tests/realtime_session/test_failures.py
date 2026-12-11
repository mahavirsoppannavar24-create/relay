"""Provider failures, hangup in every state, maximum call duration and backpressure."""

from __future__ import annotations

import pytest

from relay.dialogue.types import ToolCall
from relay.domain.errors import ProviderError
from relay.realtime.contracts import (
    CallDisconnected,
    EndCause,
    PacingConfig,
    ToolFinished,
)
from relay.realtime.protocols import RecognizerFailure, StopReason
from relay.realtime.session.state import TurnState
from tests.realtime_session.harness import (
    Call,
    FlakyDialogueModel,
    FlakySynthesizer,
    TimedSynthesizer,
    make_config,
    say,
    side_effect_tool,
)
from tests.testkit.realtime import (
    ScriptedDialogueModel,
    ScriptedSynthesizer,
    text_response,
    tool_response,
)

LONG = (
    "Your request was received on Monday, and a plumber has been assigned to visit your "
    "unit between nine and noon tomorrow so please make sure someone is home to let them in."
)
FALLBACK = "Sorry, this line is not working; we will text you to continue."


def _stt_failure(at: float) -> tuple[float, RecognizerFailure]:
    return (at, RecognizerFailure(ProviderError("scripted-stt", "socket closed", retryable=True)))


def _assert_clean_end(
    call: Call,
    reason: StopReason,
    *,
    provider_failure: bool = False,
    ended_by: EndCause | None = None,
) -> None:
    assert isinstance(call.events[-1], CallDisconnected)
    assert call.events[-1].reason is reason
    assert call.events[-1].provider_failure is provider_failure
    assert call.events[-1].ended_by == ended_by
    assert call.kinds().count("CallDisconnected") == 1
    assert call.report is not None
    assert call.report.stop_reason is reason
    assert call.report.provider_failure is provider_failure
    assert call.report.ended_by == ended_by
    assert all(s.closed_at is not None for s in call.recognizer.streams)
    assert all(s.closed_at is not None for s in call.model.streams)
    assert call.synth.connections_opened == call.synth.connections_closed


# --- recognizer ------------------------------------------------------------------------------


def test_recognizer_failure_reopens_once_and_the_call_continues() -> None:
    call = Call(
        script=[_stt_failure(0.5)],
        reopen_scripts=[say(0.5, "My sink is leaking.")],
        responses=[text_response("Which unit are you in?")],
    ).run()
    first, second = call.recognizer.streams
    assert first.closed_at == pytest.approx(0.5)
    assert second.opened_at == pytest.approx(0.5)
    assert second.frames_received > 0
    assert [u.text for u in call.user_turns()] == ["My sink is leaking."]
    assert call.metrics.counts["relay.provider.errors"] == 1
    _assert_clean_end(call, StopReason.CALLER_HANGUP)


def test_second_recognizer_failure_speaks_fallback_then_hangs_up() -> None:
    call = Call(script=[_stt_failure(0.8)], reopen_scripts=[[_stt_failure(0.3)]]).run()
    assert len(call.recognizer.streams) == 2
    fallback = call.assistant_turns()[-1]
    assert fallback.heard_text == fallback.generated_text == FALLBACK
    assert call.carrier.hangup_requested_at is not None
    _assert_clean_end(
        call, StopReason.LOCAL_HANGUP, provider_failure=True, ended_by="recognizer_failure"
    )


# --- dialogue model ----------------------------------------------------------------------------


def test_dialogue_error_before_first_event_is_retried_inside_the_turn() -> None:
    inner = ScriptedDialogueModel([text_response("Which unit are you in?")])
    model = FlakyDialogueModel(inner, fail_attempts=[0])
    call = Call(script=say(1.0, "My sink is leaking."), model_override=model).run()
    assert model.attempts == 2
    answer = call.assistant_turns()[-1]
    assert answer.heard_text == "Which unit are you in?"
    _assert_clean_end(call, StopReason.CALLER_HANGUP)


@pytest.mark.parametrize(
    ("fail_attempts", "after_events", "retryable", "spoken"),
    [
        ([0, 1], 0, True, ""),  # retry also fails
        ([0], 0, False, ""),  # not retryable
        # Failed mid-stream (no retry): the clause already sent to TTS is played out; the
        # unfinished one is never spoken.
        ([0], 9, True, "Okay, let me check that for you."),
    ],
)
def test_dialogue_failure_speaks_fallback_and_ends(
    fail_attempts: list[int], after_events: int, retryable: bool, spoken: str
) -> None:
    inner = ScriptedDialogueModel(
        [text_response("Okay, let me check that for you. One moment please."), text_response("x")]
    )
    model = FlakyDialogueModel(
        inner, fail_attempts=fail_attempts, after_events=after_events, retryable=retryable
    )
    call = Call(
        script=say(1.0, "My sink is leaking."),
        model_override=model,
        hangup_at_s=20.0,
    ).run()
    texts = [t.heard_text for t in call.assistant_turns()]
    assert texts[-1] == FALLBACK
    if spoken:
        assert texts[-2] == spoken
    assert call.carrier.hangup_requested_at is not None
    _assert_clean_end(
        call, StopReason.LOCAL_HANGUP, provider_failure=True, ended_by="dialogue_failure"
    )


# --- synthesizer ----------------------------------------------------------------------------


def test_synthesizer_failure_reopens_the_connection_once() -> None:
    synth = ScriptedSynthesizer()
    flaky = FlakySynthesizer(synth, fail_starts=[1])
    call = Call(
        script=[*say(1.0, "My sink is leaking."), *say(4.0, "Are you there?")],
        responses=[text_response("Which unit?"), text_response("Yes, I am here.")],
        synth=synth,
        synth_override=flaky,
    ).run()
    assert flaky.connects == 2
    assert call.assistant_turns()[-1].heard_text == "Yes, I am here."
    assert call.metrics.counts["relay.provider.errors"] == 1
    _assert_clean_end(call, StopReason.CALLER_HANGUP)


def test_second_synthesizer_failure_hangs_up_without_audio() -> None:
    synth = ScriptedSynthesizer()
    flaky = FlakySynthesizer(synth, fail_starts=[1], fail_connects=[1])
    call = Call(
        script=say(1.0, "My sink is leaking."),
        responses=[text_response("Which unit?")],
        synth=synth,
        synth_override=flaky,
    ).run()
    assert flaky.connects == 2
    assert FALLBACK not in [u.text for u in synth.utterances]
    assert call.carrier.hangup_requested_at is not None
    _assert_clean_end(
        call, StopReason.LOCAL_HANGUP, provider_failure=True, ended_by="synthesizer_failure"
    )


# --- hangup and call length ---------------------------------------------------------------


@pytest.mark.parametrize(
    ("hangup_at", "state_at_stop"),
    [
        (0.0, TurnState.THINKING),  # greeting not yet audible
        (0.3, TurnState.SPEAKING),  # greeting playing
        (1.2, TurnState.LISTENING),
        (1.8, TurnState.THINKING),  # turn committed at 1.77 s, model not yet speaking
        (3.0, TurnState.SPEAKING),
        (4.27, TurnState.INTERRUPTED),  # stop arrives while reconciling the barge-in
    ],
)
def test_hangup_in_every_state(hangup_at: float, state_at_stop: TurnState) -> None:
    call = Call(
        script=[
            *say(1.0, "Tell me about my request."),
            *say(4.0, "wait stop I need something else", duration=0.8),
        ],
        responses=[text_response(LONG, per_token_s=0.1), text_response("Sure.")],
        hangup_at_s=hangup_at,
    ).run()
    _assert_clean_end(call, StopReason.CALLER_HANGUP)
    turns = call.assistant_turns()
    if state_at_stop in (TurnState.SPEAKING, TurnState.INTERRUPTED):
        cut = turns[-1]
        assert cut.interrupted
        assert cut.generated_text.startswith(cut.heard_text)
    if state_at_stop is TurnState.INTERRUPTED:
        assert len(call.clears()) == 1
        # Reconciliation finished (its echo drain cut short by the stop) before disconnect.
        assert call.kinds()[-2:] == ["TurnLatency", "CallDisconnected"]


def test_hangup_drains_side_effecting_tools() -> None:
    call = Call(
        script=say(1.0, "Please report my leak."),
        responses=[tool_response("", ToolCall("c1", "create_work_order", {"unit": "4B"}))],
        tools=[side_effect_tool(duration_s=3.0)],
        hangup_at_s=2.5,
    ).run()
    (finished,) = call.observer.of_type(ToolFinished)
    assert not finished.cancelled
    assert finished.result is not None
    kinds = call.kinds()
    assert kinds.index("ToolFinished") < kinds.index("CallDisconnected")
    _assert_clean_end(call, StopReason.CALLER_HANGUP)


def test_hangup_cancels_side_effecting_tools_after_the_drain_timeout() -> None:
    call = Call(
        script=say(1.0, "Please report my leak."),
        responses=[tool_response("", ToolCall("c1", "create_work_order", {"unit": "4B"}))],
        tools=[side_effect_tool(duration_s=30.0)],
        hangup_at_s=2.5,
        config=make_config(tool_drain_timeout_s=0.5),
    ).run()
    (finished,) = call.observer.of_type(ToolFinished)
    assert finished.cancelled
    assert finished.result is None
    (execution,) = call.executor.executions
    assert execution.cancelled
    assert execution.finished_at == pytest.approx(2.54 + 0.5)
    _assert_clean_end(call, StopReason.CALLER_HANGUP)


def test_max_call_duration_speaks_closing_and_hangs_up() -> None:
    call = Call(
        script=say(1.0, "Tell me about my request."),
        responses=[text_response(LONG)],
        hangup_at_s=None,
        config=make_config(max_call_s=4),
    ).run()
    closing = call.assistant_turns()[-1]
    assert closing.heard_text == "We have reached the time limit for this call. Goodbye."
    cut = call.assistant_turns()[-2]
    assert cut.interrupted
    assert call.carrier.hangup_requested_at is not None
    assert len(call.clears()) == 1
    _assert_clean_end(call, StopReason.LOCAL_HANGUP, ended_by="max_duration")


# --- backpressure ------------------------------------------------------------------------------


def test_slow_tts_underruns_but_the_utterance_completes() -> None:
    synth = ScriptedSynthesizer(realtime_factor=0.5)
    call = Call(
        script=say(1.0, "Tell me about my request."),
        responses=[text_response(LONG)],
        synth=synth,
        hangup_at_s=40.0,
    ).run()
    answer = call.assistant_turns()[-1]
    assert answer.heard_text == answer.generated_text == LONG
    assert call.synth.voiced_text(1, call.carrier.heard_ms(1)) == LONG


def test_fast_tts_is_held_back_by_the_pacer_buffer_bound() -> None:
    synth = ScriptedSynthesizer(realtime_factor=50.0)
    timed = TimedSynthesizer(synth)
    call = Call(
        script=say(1.0, "Tell me about my request."),
        responses=[text_response(LONG)],
        synth=synth,
        synth_override=timed,
        config=make_config(pacing=PacingConfig(max_buffer_ms=400)),
        hangup_at_s=16.0,
    ).run()
    answer = call.assistant_turns()[-1]
    assert answer.heard_text == LONG
    times = [t for utterance_id, t in timed.chunk_times if utterance_id.endswith(".u1")]
    audio_s = len(LONG) * synth.ms_per_char / 1000.0
    # Unthrottled, 50x real time would deliver everything within audio_s / 50. With at most
    # 400 ms buffered (+ 160 ms lead + one 100 ms chunk), the provider is paced by playback.
    assert times[-1] - times[0] >= audio_s - 0.4 - 0.16 - 0.1 - 0.1
