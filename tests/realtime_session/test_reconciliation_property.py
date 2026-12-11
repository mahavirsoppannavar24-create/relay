"""Spoken-truth reconciliation under randomized carrier latency, interrupt time and mark
spacing, checked against the scripted carrier's ground truth of what actually played.

Documented bound (``relay.realtime.session.marks``): ``heard_text`` never over-reports, and
under-reports by at most the speech in one mark spacing -- ``min_interval_ms`` plus the
longest word, since marks sit at word ends -- plus one 20 ms frame and one carrier round trip.
"""

from __future__ import annotations

import math

from hypothesis import HealthCheck, event, given, settings
from hypothesis import strategies as st

from relay.dialogue.types import DialogueRequest
from relay.realtime.contracts import MarkConfig
from relay.realtime.protocols import EndOfTurn, RecognitionEvent, SpeechStarted, TranscriptUpdate
from tests.realtime_session.harness import Call, make_config, make_context
from tests.testkit.realtime import ScriptedResponse, text_response

ANSWER = (
    "Your request was received on Monday, and a licensed plumber has been assigned to visit "
    "your apartment between nine and noon tomorrow, so please make sure that someone is at "
    "home to let them in and clear the area under the kitchen sink before they arrive."
)
MS_PER_CHAR = 60
FRAME_MS = 20


def _responses(request: DialogueRequest, index: int) -> ScriptedResponse:
    return text_response(ANSWER if index == 0 else "Okay, go ahead.")


def _script(interrupt_at: float) -> list[tuple[float, RecognitionEvent]]:
    question = "Tell me everything."
    return [
        (0.1, SpeechStarted(100)),
        (0.2, TranscriptUpdate(question, len(question), 100, 200, 0.9)),
        (0.25, EndOfTurn(250, question, 0.9)),
        (interrupt_at, SpeechStarted(int(interrupt_at * 1000))),
        (interrupt_at + 0.3, TranscriptUpdate("stop that right now", 0, 0, 0, 0.8)),
    ]


@settings(
    max_examples=200,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
@given(
    downlink_ms=st.integers(5, 300),
    uplink_ms=st.integers(5, 300),
    interrupt_at=st.floats(0.9, 6.0),
    min_interval_ms=st.integers(0, 600),
)
def test_heard_text_never_over_reports_and_is_bounded(
    downlink_ms: int, uplink_ms: int, interrupt_at: float, min_interval_ms: int
) -> None:
    call = Call(
        context=make_context(greeting=""),
        script=_script(interrupt_at),
        responses=_responses,
        downlink_ms=downlink_ms,
        uplink_ms=uplink_ms,
        hangup_at_s=interrupt_at + 3.0,
        config=make_config(marks=MarkConfig(min_interval_ms=min_interval_ms)),
    ).run()

    answer = call.assistant_turns()[0]
    assert answer.interrupted
    event("clear sent" if call.clears() else "interrupted before audio")
    event("partially heard" if answer.heard_text else "nothing heard")
    # Interrupted early, the model was cut off too: generated is itself a prefix.
    assert ANSWER.startswith(answer.generated_text)
    assert answer.generated_text.startswith(answer.heard_text)
    truth = call.synth.voiced_text(0, call.carrier.heard_ms(0))
    assert truth.startswith(answer.heard_text), (answer.heard_text, truth)

    rtt_ms = downlink_ms + uplink_ms
    longest_word = max(len(w) for w in ANSWER.split()) + 1  # word plus its separator
    bound_ms = min_interval_ms + longest_word * MS_PER_CHAR + FRAME_MS + rtt_ms
    shortfall = len(truth) - len(answer.heard_text)
    assert shortfall <= math.ceil(bound_ms / MS_PER_CHAR) + 1, (shortfall, bound_ms)
