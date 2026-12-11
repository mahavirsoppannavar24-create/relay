"""Barge-in candidate classification.

A candidate is caller speech while the agent is thinking or speaking. It interrupts only
when all of the following hold:

* it has lasted ``min_speech_ms`` since speech onset;
* it has at least ``min_words`` words that are not backchannels ("uh huh", "okay");
* it is not echo of our own audio: the share of the caller's words that also occur in the
  text currently playing is below ``echo_similarity``.

Echo similarity is a token-overlap ratio (multiset intersection over the caller's word
count). It is cheap, deterministic and robust to recognizer word-boundary noise; its known
weakness is a caller who interrupts by repeating the agent's own words, which is treated as
echo until they say something new.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum

from relay.realtime.contracts import BargeInConfig
from relay.realtime.session.state import TIME_EPSILON_S

_APOSTROPHES = str.maketrans("", "", "'" + chr(0x2019))
_NON_WORD = re.compile(r"[\W_]+")


def words(text: str) -> list[str]:
    """Casefolded word tokens with punctuation removed (``"uh-huh"`` -> ``["uh", "huh"]``)."""
    return _NON_WORD.sub(" ", text.casefold().translate(_APOSTROPHES)).split()


def compact(text: str) -> str:
    """Normalised form for equality comparisons: casefolded, no punctuation or spaces."""
    return "".join(words(text))


def content_words(tokens: Sequence[str], backchannels: Sequence[str]) -> list[str]:
    """Tokens left after removing backchannel phrases, longest phrases first."""
    phrases = sorted({tuple(words(b)) for b in backchannels if words(b)}, key=len, reverse=True)
    out: list[str] = []
    i = 0
    while i < len(tokens):
        for phrase in phrases:
            if tuple(tokens[i : i + len(phrase)]) == phrase:
                i += len(phrase)
                break
        else:
            out.append(tokens[i])
            i += 1
    return out


def echo_ratio(caller: Sequence[str], playing_text: str) -> float:
    if not caller:
        return 0.0
    overlap = Counter(caller) & Counter(words(playing_text))
    return sum(overlap.values()) / len(caller)


@dataclass(slots=True)
class BargeInCandidate:
    started_at: float
    text: str = ""


class Verdict(StrEnum):
    PENDING = "pending"
    CONFIRM = "confirm"
    BACKCHANNEL = "backchannel"
    ECHO = "echo"


@dataclass(frozen=True, slots=True)
class BargeInDecision:
    verdict: Verdict
    wake_at: float | None = None


def evaluate(
    candidate: BargeInCandidate, now: float, playing_text: str, cfg: BargeInConfig
) -> BargeInDecision:
    tokens = words(candidate.text)
    if tokens and echo_ratio(tokens, playing_text) >= cfg.echo_similarity:
        return BargeInDecision(Verdict.ECHO)
    content = content_words(tokens, cfg.backchannels)
    if len(content) < cfg.min_words:
        if tokens and not content:
            return BargeInDecision(Verdict.BACKCHANNEL)
        return BargeInDecision(Verdict.PENDING)
    due = candidate.started_at + cfg.min_speech_ms / 1000.0
    if now + TIME_EPSILON_S < due:
        return BargeInDecision(Verdict.PENDING, due)
    return BargeInDecision(Verdict.CONFIRM)
