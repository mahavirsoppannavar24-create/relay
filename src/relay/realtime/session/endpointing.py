"""User-turn accumulation and the endpointing decision.

The accumulator folds recognizer events into the text of the caller's current turn. It
tracks three things the recognizer contract makes awkward:

* ``TranscriptUpdate.turn_text`` is cumulative for the *provider's* turn, which resets only
  at ``EndOfTurn``. When the engine commits on silence, the provider keeps extending the same
  cumulative text, so the committed prefix is remembered (``consumed``) and stripped from
  later updates; otherwise one utterance would be committed twice.
* A provider end-of-turn may be followed, within ``provider_grace_ms``, by a trailing final
  segment; segments are joined rather than replaced.
* A recognizer reconnect restarts cumulative text from scratch.

``decide`` is a pure function of the accumulator and the loop time, returning either a
commit reason or the next time the decision could change.
"""

from __future__ import annotations

from dataclasses import dataclass

from relay.realtime.contracts import EndpointingConfig, EndpointReason
from relay.realtime.protocols import EndOfTurn, TranscriptUpdate
from relay.realtime.session.state import TIME_EPSILON_S

ENDPOINTING_MODES = ("provider", "silence", "hybrid")
_TERMINAL = (".", "?", "!")


def join_text(left: str, right: str) -> str:
    left, right = left.strip(), right.strip()
    if left and right:
        return f"{left} {right}"
    return left or right


@dataclass(slots=True)
class TurnAccumulator:
    base: str = ""
    """Text folded in from provider turns that already ended (within this user turn)."""
    live: str = ""
    """Current provider turn's text beyond ``consumed``."""
    live_final: bool = True
    consumed: str = ""
    """Prefix of the current provider turn's cumulative text that was already committed
    (or deliberately discarded) as part of an earlier user turn."""
    provider_text: str = ""
    """Latest cumulative text of the current provider turn, including ``consumed``."""
    last_activity: float | None = None
    """Loop time of the last change in recognized speech (new words or speech onset)."""
    last_change: float | None = None
    """Loop time the turn text last changed (drives speculation stability)."""
    speech_started_at: float | None = None
    provider_end_at: float | None = None
    """Loop time of the provider's end-of-turn signal awaiting its grace period."""
    confidence: float | None = None

    @property
    def text(self) -> str:
        return join_text(self.base, self.live)

    def on_speech_started(self, now: float) -> None:
        self.last_activity = now
        if self.speech_started_at is None:
            self.speech_started_at = now

    def on_update(self, update: TranscriptUpdate, now: float) -> bool:
        """Fold an interim/final update; returns whether the turn text changed."""
        cumulative = update.turn_text
        cut = len(self.consumed)
        # A provider revising text it had already finalised is outside its contract; the
        # engine keeps the committed length rather than re-committing revised words.
        live = cumulative[cut:] if len(cumulative) > cut else ""
        before = self.text
        self.provider_text = cumulative
        self.live = live
        self.live_final = update.final_chars >= len(cumulative.rstrip())
        if update.confidence is not None:
            self.confidence = update.confidence
        changed = self.text != before
        if changed:
            self.last_activity = now
            self.last_change = now
            if self.speech_started_at is None:
                self.speech_started_at = now
        return changed

    def on_end_of_turn(self, event: EndOfTurn, now: float, *, track_provider: bool) -> bool:
        """Fold the provider's final turn text; returns whether the turn text changed."""
        cumulative = event.turn_text or self.provider_text
        cut = len(self.consumed)
        tail = cumulative[cut:] if len(cumulative) > cut else ""
        before = self.text
        self.base = join_text(self.base, tail)
        self.live = ""
        self.live_final = True
        self.consumed = ""
        self.provider_text = ""
        if event.confidence is not None:
            self.confidence = event.confidence
        changed = self.text != before
        if changed:
            self.last_change = now
        if track_provider and self.text:
            self.provider_end_at = now
        return changed

    def on_provider_reset(self) -> None:
        """The recognition stream was reopened: keep what was heard, restart cumulation."""
        self.base = join_text(self.base, self.live)
        self.live = ""
        self.live_final = True
        self.consumed = ""
        self.provider_text = ""

    def take(self) -> str:
        """Return the turn text and start a new turn, remembering what the provider has
        already delivered so it is not delivered again."""
        text = self.text
        self.discard()
        return text

    def discard(self) -> None:
        self.consumed = self.provider_text
        self.base = ""
        self.live = ""
        self.live_final = True
        self.last_activity = None
        self.last_change = None
        self.speech_started_at = None
        self.provider_end_at = None
        self.confidence = None


@dataclass(frozen=True, slots=True)
class EndpointDecision:
    reason: EndpointReason | None = None
    wake_at: float | None = None
    withdraw_provider_end: bool = False
    """The provider's end-of-turn was premature (the caller resumed during the grace
    period); the caller should clear ``provider_end_at``."""


def decide(acc: TurnAccumulator, now: float, cfg: EndpointingConfig) -> EndpointDecision:
    text = acc.text
    if len(text) < max(1, cfg.min_chars):
        return EndpointDecision(withdraw_provider_end=acc.provider_end_at is not None)
    wakes: list[float] = []
    withdraw = False
    if cfg.mode in ("provider", "hybrid") and acc.provider_end_at is not None:
        due = acc.provider_end_at + cfg.provider_grace_ms / 1000.0
        if now + TIME_EPSILON_S >= due:
            if acc.live_final:
                return EndpointDecision(EndpointReason.PROVIDER)
            withdraw = True
        else:
            wakes.append(due)
    if cfg.mode in ("silence", "hybrid") and acc.last_activity is not None:
        if acc.live_final and text.endswith(_TERMINAL):
            due = acc.last_activity + cfg.min_silence_ms / 1000.0
            if now + TIME_EPSILON_S >= due:
                return EndpointDecision(EndpointReason.SILENCE_COMPLETE, None, withdraw)
            wakes.append(due)
        due = acc.last_activity + cfg.max_silence_ms / 1000.0
        if now + TIME_EPSILON_S >= due:
            return EndpointDecision(EndpointReason.SILENCE_MAX, None, withdraw)
        wakes.append(due)
    return EndpointDecision(None, min(wakes) if wakes else None, withdraw)
