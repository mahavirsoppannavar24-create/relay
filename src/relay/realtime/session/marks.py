"""Playback marks and spoken-truth reconciliation.

For each utterance the engine places carrier marks named ``u<seq>.<k>`` immediately after
the 20 ms frame that completes a TTS text checkpoint, at most once per ``min_interval_ms``
of audio, plus a final mark after the last frame. The ledger maps each mark to
``(audio_offset_ms, text_offset)``.

Carriers echo a mark when playback reaches it *and* echo every pending mark when the buffer
is cleared, without saying which. The rule is therefore conservative:

    heard(utterance) = text_offset of the last mark whose echo was received before
                       ``clear`` was sent for that utterance;
                       with no clear, the last echoed mark (the final mark = full text).

An echo received before we sent ``clear`` was generated before the carrier received it, so
it reports audio that really played; anything after is ambiguous and ignored for the heard
prefix (it is still counted so the ledger can tell when the carrier has drained).

Guarantee (exercised by the property test): ``heard`` never exceeds what played. It falls
short by at most the speech in one mark spacing (``min_interval_ms`` plus the longest word,
because marks sit at word ends), one frame (a mark follows the frame completing its
checkpoint), and one carrier round trip (an echo in flight when ``clear`` is sent does not
count).

The ledger is the one structure written from several tasks (response TTS readers place
marks, the pacer records sends, the transport reader records echoes, the controller records
``clear``); every operation is synchronous, so no interleaving can split an update.
"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass, field

from relay.realtime.protocols import TextCheckpoint


@dataclass(frozen=True, slots=True)
class MarkEntry:
    name: str
    seq: int
    index: int
    audio_offset_ms: int
    text_offset: int
    final: bool


@dataclass(slots=True)
class UtteranceMarks:
    seq: int
    placed: list[MarkEntry] = field(default_factory=list)
    sent: int = 0
    echoed: int = 0
    last_echoed_offset: int = 0
    final_echoed_before_clear: bool = False
    clear_sent_at: float | None = None
    heard_at_clear: int | None = None


def mark_name(seq: int, index: int) -> str:
    return f"u{seq}.{index}"


class MarkLedger:
    def __init__(self) -> None:
        self._utterances: dict[int, UtteranceMarks] = {}
        self._by_name: dict[str, MarkEntry] = {}
        self.changed = asyncio.Event()
        """Set on every echo; waiters clear it before waiting."""

    def open(self, seq: int) -> UtteranceMarks:
        marks = self._utterances.get(seq)
        if marks is None:
            marks = self._utterances[seq] = UtteranceMarks(seq)
        return marks

    def get(self, seq: int) -> UtteranceMarks | None:
        return self._utterances.get(seq)

    def place(self, seq: int, audio_offset_ms: int, text_offset: int, *, final: bool) -> MarkEntry:
        marks = self.open(seq)
        index = len(marks.placed)
        entry = MarkEntry(mark_name(seq, index), seq, index, audio_offset_ms, text_offset, final)
        marks.placed.append(entry)
        self._by_name[entry.name] = entry
        return entry

    def on_sent(self, name: str) -> None:
        entry = self._by_name.get(name)
        if entry is not None:
            self._utterances[entry.seq].sent += 1

    def on_echo(self, name: str) -> MarkEntry | None:
        entry = self._by_name.get(name)
        if entry is None:
            return None
        marks = self._utterances[entry.seq]
        marks.echoed = max(marks.echoed, entry.index + 1)
        if marks.clear_sent_at is None:
            # Carriers play (and echo) in send order, so the latest echo is the furthest.
            marks.last_echoed_offset = max(marks.last_echoed_offset, entry.text_offset)
            if entry.final:
                marks.final_echoed_before_clear = True
        self.changed.set()
        return entry

    def note_clear_sent(self, seqs: Iterable[int], *, at: float) -> None:
        for seq in seqs:
            marks = self.open(seq)
            if marks.clear_sent_at is None:
                marks.clear_sent_at = at
                marks.heard_at_clear = marks.last_echoed_offset

    def heard_offset(self, seq: int) -> int:
        marks = self._utterances.get(seq)
        if marks is None:
            return 0
        if marks.heard_at_clear is not None:
            return marks.heard_at_clear
        return marks.last_echoed_offset

    def played(self, seq: int) -> bool:
        marks = self._utterances.get(seq)
        return marks is not None and marks.final_echoed_before_clear

    def outstanding(self, seq: int) -> int:
        marks = self._utterances.get(seq)
        return 0 if marks is None else max(0, marks.sent - marks.echoed)


class MarkPlacer:
    """Decides, frame by frame, where one utterance's marks go."""

    def __init__(
        self, ledger: MarkLedger, seq: int, *, min_interval_ms: int, frame_ms: int
    ) -> None:
        self._ledger = ledger
        self._seq = seq
        self._interval = min_interval_ms
        self._frame_ms = frame_ms
        self._pending: deque[TextCheckpoint] = deque()
        self._last_mark_ms = 0
        self._frames = 0
        ledger.open(seq)

    @property
    def frames(self) -> int:
        return self._frames

    def add(self, checkpoints: Iterable[TextCheckpoint]) -> None:
        self._pending.extend(checkpoints)

    def frame_queued(self) -> MarkEntry | None:
        """Account one more frame; return the mark to send right after it, if any."""
        self._frames += 1
        end_ms = self._frames * self._frame_ms
        chosen: TextCheckpoint | None = None
        while self._pending and self._pending[0].audio_offset_ms <= end_ms:
            checkpoint = self._pending.popleft()
            if checkpoint.audio_offset_ms - self._last_mark_ms >= self._interval:
                chosen = checkpoint
        if chosen is None:
            return None
        self._last_mark_ms = chosen.audio_offset_ms
        return self._ledger.place(
            self._seq, chosen.audio_offset_ms, chosen.text_offset, final=False
        )

    def final(self, text_length: int) -> MarkEntry:
        return self._ledger.place(self._seq, self._frames * self._frame_ms, text_length, final=True)


def word_aligned_prefix(text: str, offset: int) -> str:
    """``text[:offset]`` cut back to a word boundary and stripped of trailing space.

    Checkpoints from conforming adapters already sit at word ends; this guards the history
    against an adapter whose alignment lands mid-word.
    """
    offset = max(0, min(offset, len(text)))
    if 0 < offset < len(text) and not text[offset].isspace() and not text[offset - 1].isspace():
        cut = max(text.rfind(" ", 0, offset), text.rfind("\n", 0, offset))
        offset = cut + 1 if cut >= 0 else 0
    return text[:offset].rstrip()
