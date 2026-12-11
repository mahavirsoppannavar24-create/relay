"""Turn state and the controller's inbox vocabulary.

Every input to the turn state machine is one of the inbox messages below; the controller
is the only task that consumes them and the only task that mutates turn state.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from relay.realtime.protocols import (
    CallInfo,
    EndOfTurn,
    SpeechStarted,
    StopReason,
    TranscriptUpdate,
)

TIME_EPSILON_S = 1e-6
"""Tolerance for comparing loop times against computed deadlines. Deadlines are sums of
floats, and a timer that fires exactly at a deadline must count as having reached it."""


class TurnState(StrEnum):
    LISTENING = "listening"
    THINKING = "thinking"
    """A response is running but none of its audio has been queued yet."""
    SPEAKING = "speaking"
    """Audio of the active response has been queued for playback (it may still be playing
    at the carrier after the response itself has finished)."""
    INTERRUPTED = "interrupted"
    """Between barge-in confirmation and reconciliation of the interrupted response."""
    ENDED = "ended"


class ResponseKind(StrEnum):
    GREETING = "greeting"
    DIALOGUE = "dialogue"
    FALLBACK = "fallback"
    CLOSING = "closing"


class ResponseOutcome(StrEnum):
    COMPLETED = "completed"
    DIALOGUE_FAILED = "dialogue_failed"
    SYNTH_FAILED = "synth_failed"


# --- inbox messages ---------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class StreamBegan:
    call: CallInfo


@dataclass(frozen=True, slots=True)
class StreamEnded:
    reason: StopReason
    detail: str = ""


@dataclass(frozen=True, slots=True)
class Recognition:
    event: SpeechStarted | TranscriptUpdate | EndOfTurn


@dataclass(frozen=True, slots=True)
class RecognizerReopened:
    """The recognition stream was replaced; its cumulative turn text starts over."""


@dataclass(frozen=True, slots=True)
class RecognizerLost:
    detail: str


@dataclass(frozen=True, slots=True)
class Dtmf:
    digit: str


@dataclass(frozen=True, slots=True)
class MarkEchoed:
    name: str


@dataclass(frozen=True, slots=True)
class FirstFrameSent:
    seq: int
    at: float


@dataclass(frozen=True, slots=True)
class AudioQueued:
    response_id: int


@dataclass(frozen=True, slots=True)
class ResponseDone:
    response_id: int
    outcome: ResponseOutcome
    detail: str = ""


type InboxMessage = (
    StreamBegan
    | StreamEnded
    | Recognition
    | RecognizerReopened
    | RecognizerLost
    | Dtmf
    | MarkEchoed
    | FirstFrameSent
    | AudioQueued
    | ResponseDone
)
