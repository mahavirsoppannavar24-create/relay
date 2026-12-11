"""Turn-taking on the virtual clock: greeting, endpointing modes, DTMF, turn ids, latency."""

from __future__ import annotations

import itertools

import pytest

from relay.dialogue.types import Message, TextPart
from relay.realtime.contracts import (
    AssistantTurnCommitted,
    CallConnected,
    CallDisconnected,
    EndpointingConfig,
    EndpointReason,
    TurnLatency,
    VoiceSessionRunner,
)
from relay.realtime.protocols import StopReason
from relay.realtime.session import VoiceSession
from tests.realtime_session.harness import Call, make_config, make_context, say
from tests.testkit.realtime import text_response


def test_voice_session_satisfies_the_runner_contract() -> None:
    runner: VoiceSessionRunner = VoiceSession()
    assert runner is not None


def test_greeting_then_provider_endpointed_turn() -> None:
    call = Call(
        script=say(1.0, "My kitchen sink is leaking."),
        responses=[text_response("Sorry to hear that. Which unit are you in?")],
    ).run()

    assert call.kinds() == [
        "CallConnected",
        "AssistantTurnCommitted",
        "UserTurnCommitted",
        "AssistantTurnCommitted",
        "TurnLatency",
        "CallDisconnected",
    ]
    greeting, answer = call.assistant_turns()
    assert (greeting.turn_id, greeting.heard_text, greeting.interrupted) == (
        "conv-1:1",
        "Hello.",
        False,
    )
    (user,) = call.user_turns()
    assert (user.turn_id, user.text, user.reason) == (
        "conv-1:2",
        "My kitchen sink is leaking.",
        EndpointReason.PROVIDER,
    )
    assert answer.turn_id == "conv-1:3"
    assert (
        answer.heard_text == answer.generated_text == "Sorry to hear that. Which unit are you in?"
    )
    assert not answer.interrupted
    assert isinstance(call.events[0], CallConnected)
    stopped = call.events[-1]
    assert isinstance(stopped, CallDisconnected)
    assert stopped.reason is StopReason.CALLER_HANGUP

    # Provider end-of-turn at 1.65 s plus 120 ms grace; finalize() is called on commit.
    (stream,) = call.recognizer.streams
    assert stream.finalize_calls == [pytest.approx(1.77)]
    (request,) = call.model.requests
    assert request.messages == (Message("user", (TextPart("My kitchen sink is leaking."),)),)
    # The greeting cannot open a history (it must start with a user message), so the
    # model is told about it in the system prompt.
    assert '"Hello."' in request.system
    assert request.metadata == {"conversation_id": "conv-1", "turn_id": "conv-1:3"}
    assert call.report is not None
    assert (call.report.turns, call.report.interruptions) == (1, 0)
    assert call.report.stop_reason is StopReason.CALLER_HANGUP
    # Every provider connection was closed by its owner.
    assert call.synth.connections_opened == call.synth.connections_closed == 1
    assert stream.closed_at is not None
    assert all(s.closed_at is not None and s.completed for s in call.model.streams)


@pytest.mark.parametrize(
    ("mode", "text", "end_of_turn", "reason", "commit_at"),
    [
        ("silence", "The heater is broken.", False, EndpointReason.SILENCE_COMPLETE, 1.6 + 0.45),
        ("silence", "the heater is broken", False, EndpointReason.SILENCE_MAX, 1.6 + 1.1),
        ("hybrid", "The heater is broken.", False, EndpointReason.SILENCE_COMPLETE, 1.6 + 0.45),
        ("hybrid", "the heater is broken", True, EndpointReason.PROVIDER, 1.65 + 0.12),
        ("provider", "The heater is broken.", True, EndpointReason.PROVIDER, 1.65 + 0.12),
        # Silence mode ignores the provider's end-of-turn and waits out max silence.
        ("silence", "the heater is broken", True, EndpointReason.SILENCE_MAX, 1.6 + 1.1),
    ],
)
def test_endpointing_modes(
    mode: str, text: str, end_of_turn: bool, reason: EndpointReason, commit_at: float
) -> None:
    call = Call(
        script=say(1.0, text, end_of_turn=end_of_turn),
        responses=[text_response("Okay.")],
        config=make_config(endpointing=EndpointingConfig(mode=mode)),
    ).run()
    (user,) = call.user_turns()
    assert user.reason is reason
    assert user.text == text
    assert call.recognizer.streams[0].finalize_calls == [pytest.approx(commit_at)]


def test_provider_mode_never_commits_on_silence() -> None:
    call = Call(
        script=say(1.0, "the heater is broken", end_of_turn=False),
        responses=[],
        config=make_config(endpointing=EndpointingConfig(mode="provider")),
    ).run()
    assert call.user_turns() == []
    assert call.model.requests == []


def test_dtmf_answers_an_open_question() -> None:
    call = Call(
        context=make_context(greeting="Is this about an existing request?"),
        dtmf=[(3.0, "1")],
        responses=[text_response("Thanks, let me find it.")],
    ).run()
    (user,) = call.user_turns()
    assert (user.text, user.reason) == ("1", EndpointReason.DTMF)
    assert call.recognizer.streams[0].finalize_calls == [pytest.approx(3.04)]


def test_dtmf_without_an_open_question_is_ignored() -> None:
    call = Call(dtmf=[(3.0, "1")], responses=[]).run()
    assert call.user_turns() == []


def test_turn_latency_for_a_scripted_turn() -> None:
    call = Call(
        script=say(1.0, "Please log a leak."),
        responses=[
            text_response("Okay, I have logged that for you. Anything else?", first_token_s=0.25)
        ],
    ).run()
    (latency,) = call.observer.of_type(TurnLatency)
    (user,) = call.user_turns()
    assert latency.turn_id == user.turn_id
    # Commit at 1.77 s; first token 250 ms later; the first clause is complete when the
    # whitespace after "you." arrives (7 deltas later, +140 ms); TTS first audio 150 ms after
    # the push, plus one 100 ms chunk produced at 5x real time (20 ms); prefill is met by that
    # chunk, so the first frame goes out immediately.
    assert latency.endpoint_to_first_token_ms == pytest.approx(250.0)
    assert latency.endpoint_to_first_audio_ms == pytest.approx(250.0 + 140.0 + 150.0 + 20.0)
    assert latency.first_token_to_first_audio_ms == pytest.approx(140.0 + 150.0 + 20.0)
    assert latency.speculative_hit is False
    recorded = {name for name, _, _ in call.metrics.latencies}
    assert {
        "relay.voice.endpoint_to_first_token",
        "relay.voice.endpoint_to_first_audio",
        "relay.voice.first_token_to_first_audio",
    } <= recorded


def test_pacer_keeps_a_20ms_cadence_with_a_slow_observer() -> None:
    call = Call(
        script=say(1.0, "Please log a leak."),
        responses=[
            text_response("Okay, I have logged that leak for you and someone will call you back.")
        ],
        observer_delay_s=0.5,
        hangup_at_s=12.0,
    ).run()
    media = [op.at for op in call.carrier.sent if op.kind == "media" and op.tag and op.tag[0] == 1]
    gaps = [round(b - a, 6) for a, b in itertools.pairwise(media)]
    # The first lead_ms (160 ms = 8 frames, plus the frame due now) go out as soon as TTS
    # delivers them; after that frames leave exactly every 20 ms although every observer
    # call takes 500 ms.
    assert sum(1 for g in gaps[:9] if g == 0.0) >= 7
    steady = gaps[9:]
    assert set(steady) == {0.02}
    assert len(steady) > 100
    # The observer still saw every event, in order.
    assert call.kinds()[-1] == "CallDisconnected"
    answer = call.assistant_turns()[-1]
    assert isinstance(answer, AssistantTurnCommitted)
    assert answer.heard_text == answer.generated_text
