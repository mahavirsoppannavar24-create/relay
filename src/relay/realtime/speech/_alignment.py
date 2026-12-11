"""Mapping provider word timings onto the text the engine pushed.

The engine places playback marks at ``TextCheckpoint``s and later truncates the assistant
turn to the text before the last mark the caller heard, so a checkpoint must never claim
more text than has been voiced by its audio offset. Providers do not report timings in the
pushed text's coordinates: they report words (Cartesia) or characters (ElevenLabs) of
*their* rendering of it, which may differ by case, punctuation spacing, or normalisation
("25" voiced as "twenty five", "Dr." as "doctor").

``WordAligner`` walks both word sequences monotonically:

* a provider word that matches (case- and punctuation-insensitively) the next pushed word,
  or one of the next ``lookahead`` pushed words, completes that pushed word at the
  provider word's end time;
* a provider word that matches nothing is part of a normalised rendering of the current
  pushed word (or an insertion) and completes nothing by itself;
* when a match skips pushed words and unmatched provider words came before it, those
  provider words rendered the first skipped word, which therefore completes at the end of
  the last of them ("25" voiced as "twenty five" completes when "five" ends). Any further
  skipped words are only known to be voiced by the end of the matching word, so they are
  covered by its checkpoint.

Checkpoints sit at pushed word ends (after attached punctuation), so the heard prefix the
engine computes is always word-aligned. Text that cannot be aligned (for example a trailing
number) is covered by the final checkpoint the stream emits when the provider reports the
utterance complete. A false match inside the lookahead window is the only way a checkpoint
can run ahead of the audio; it requires a provider word to equal a later pushed word while
voicing an earlier one, and is bounded by ``lookahead`` words.
"""

from __future__ import annotations

import math
import re
from collections.abc import Sequence
from dataclasses import dataclass

from relay.realtime.protocols import TextCheckpoint

_WORD = re.compile(r"\S+")


@dataclass(frozen=True, slots=True)
class TimedWord:
    text: str
    end_ms: float
    """End of the word in utterance time (ms of synthesized audio since utterance start)."""


def normalize_word(word: str) -> str:
    return "".join(ch for ch in word.casefold() if ch.isalnum())


class WordAligner:
    def __init__(self, *, lookahead: int = 4) -> None:
        if lookahead < 0:
            raise ValueError("lookahead must be non-negative")
        self._lookahead = lookahead
        self._text = ""
        self._ends: list[int] = []
        self._norms: list[str] = []
        self._next = 0
        self._prev_end_ms: float | None = None
        self._expansion_pending = False
        self._last_text = 0
        self._last_audio = 0

    @property
    def text_length(self) -> int:
        return len(self._text)

    def extend(self, text: str) -> None:
        if not text:
            return
        # Only the last pushed word can change (when the new text continues it); every
        # earlier word, and therefore every index below ``_next``, stays valid.
        rescan_from = self._ends[-1] if self._ends else 0
        if self._ends and rescan_from == len(self._text) and not text[0].isspace():
            del self._ends[-1]
            del self._norms[-1]
            rescan_from = self._ends[-1] if self._ends else 0
            self._next = min(self._next, len(self._ends))
        self._text += text
        for match in _WORD.finditer(self._text, rescan_from):
            self._ends.append(match.end())
            self._norms.append(normalize_word(match.group()))

    def feed(self, words: Sequence[TimedWord]) -> list[TextCheckpoint]:
        checkpoints: list[TextCheckpoint] = []
        for word in words:
            checkpoints.extend(self._feed_one(word))
        return checkpoints

    def _feed_one(self, word: TimedWord) -> list[TextCheckpoint]:
        norm = normalize_word(word.text)
        if not norm:
            return []
        limit = min(len(self._norms), self._next + self._lookahead + 1)
        match = next((j for j in range(self._next, limit) if self._norms[j] == norm), None)
        if match is None:
            self._prev_end_ms = max(word.end_ms, self._prev_end_ms or 0.0)
            self._expansion_pending = True
            return []
        out: list[TextCheckpoint] = []
        if self._expansion_pending and self._prev_end_ms is not None:
            rendered = next((k for k in range(self._next, match) if self._norms[k]), None)
            if rendered is not None:
                out.extend(self._checkpoint(self._prev_end_ms, self._ends[rendered]))
        out.extend(self._checkpoint(word.end_ms, self._ends[match]))
        self._next = match + 1
        self._prev_end_ms = max(word.end_ms, self._prev_end_ms or 0.0)
        self._expansion_pending = False
        return out

    def _checkpoint(self, end_ms: float, text_offset: int) -> list[TextCheckpoint]:
        if text_offset <= self._last_text:
            return []
        # Round up and never move backwards: a later audio offset only under-reports.
        audio = max(math.ceil(end_ms), self._last_audio)
        self._last_text, self._last_audio = text_offset, audio
        return [TextCheckpoint(audio_offset_ms=audio, text_offset=text_offset)]


class CharWordGrouper:
    """Turns per-character alignment (ElevenLabs) into words with end times.

    A word may span two audio chunks, so the partial word is carried until whitespace or
    ``flush``.
    """

    def __init__(self) -> None:
        self._chars: list[str] = []
        self._end_ms = 0.0

    def feed(
        self,
        chars: Sequence[str],
        starts_ms: Sequence[float],
        durations_ms: Sequence[float],
        base_ms: float,
    ) -> list[TimedWord]:
        words: list[TimedWord] = []
        for char, start, duration in zip(chars, starts_ms, durations_ms, strict=False):
            if not char or char.isspace():
                words.extend(self.flush())
                continue
            self._chars.append(char)
            self._end_ms = base_ms + float(start) + float(duration)
        return words

    def flush(self) -> list[TimedWord]:
        if not self._chars:
            return []
        word = TimedWord("".join(self._chars), self._end_ms)
        self._chars.clear()
        return [word]
