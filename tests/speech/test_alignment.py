"""Word-end checkpoint mapping: examples and the never-over-report property."""

from __future__ import annotations

import itertools
from collections.abc import Sequence

from hypothesis import given, settings
from hypothesis import strategies as st

from relay.realtime.protocols import TextCheckpoint
from relay.realtime.speech._alignment import CharWordGrouper, TimedWord, WordAligner


def aligned(pushed: list[str], provider: Sequence[tuple[str, float]]) -> list[TextCheckpoint]:
    aligner = WordAligner()
    for chunk in pushed:
        aligner.extend(chunk)
    return aligner.feed([TimedWord(w, end) for w, end in provider])


def test_checkpoints_sit_at_word_ends_including_punctuation() -> None:
    text = "Sure, I can help."
    cps = aligned([text], [("sure", 300), ("I", 420), ("can", 610), ("help", 900.2)])
    assert cps == [
        TextCheckpoint(300, len("Sure,")),
        TextCheckpoint(420, len("Sure, I")),
        TextCheckpoint(610, len("Sure, I can")),
        TextCheckpoint(901, len(text)),  # rounded up: later only under-reports
    ]


def test_normalised_numbers_complete_when_the_next_word_matches() -> None:
    text = "Unit 25 is ready."
    provider = [("Unit", 200), ("twenty", 500), ("five", 800), ("is", 950), ("ready", 1300)]
    assert aligned([text], provider) == [
        TextCheckpoint(200, len("Unit")),
        # "25" was voiced before "is" started: it completes at the end of "five".
        TextCheckpoint(800, len("Unit 25")),
        TextCheckpoint(950, len("Unit 25 is")),
        TextCheckpoint(1300, len(text)),
    ]


def test_trailing_unalignable_text_produces_no_checkpoint() -> None:
    # Left to the stream's final checkpoint, which is placed at the true end of audio.
    assert aligned(["Call 911"], [("Call", 300), ("nine", 600), ("one", 800)]) == [
        TextCheckpoint(300, 4)
    ]


def test_text_pushed_in_pieces_and_words_split_across_pushes() -> None:
    aligner = WordAligner()
    aligner.extend("The plumb")
    aligner.extend("er is on ")
    aligner.extend("the way.")
    cps = aligner.feed(
        [TimedWord(w, t) for w, t in [("the", 100), ("plumber", 400), ("is", 500), ("way", 900)]]
    )
    # "on the" produced no provider words: they are only known to be voiced by the end of
    # "way", so the next checkpoint covers them.
    assert cps == [
        TextCheckpoint(100, 3),
        TextCheckpoint(400, 11),
        TextCheckpoint(500, 14),
        TextCheckpoint(900, len("The plumber is on the way.")),
    ]


def test_provider_tokens_without_letters_are_ignored() -> None:
    assert aligned(["Yes - done."], [("Yes", 200), ("-", 250), ("done", 600)]) == [
        TextCheckpoint(200, 3),
        TextCheckpoint(600, len("Yes - done.")),
    ]


def test_char_grouper_carries_words_across_chunks() -> None:
    grouper = CharWordGrouper()
    first = grouper.feed(list("Hi the"), [0, 50, 100, 150, 200, 250], [50] * 6, base_ms=0)
    second = grouper.feed(list("re you"), [0, 50, 100, 150, 200, 250], [50] * 6, base_ms=300)
    assert first == [TimedWord("Hi", 100)]
    assert second == [TimedWord("there", 400)]
    assert grouper.flush() == [TimedWord("you", 600)]


# --- property: checkpoints never claim text that has not been voiced -------------------------

_pushed_word = st.text(alphabet="abcdefgh", min_size=1, max_size=6)
_suffix = st.sampled_from(["", ",", ".", "?"])


type Rendering = list[tuple[str, float, float]]


@st.composite
def scenario(draw: st.DrawFn) -> tuple[list[str], Rendering, list[float]]:
    """Pushed words, a provider rendering, and when each pushed word was fully voiced.

    Each pushed word is rendered as itself (case/punctuation varied), as an expansion of
    one to three tokens that cannot equal any pushed word (letters outside a-h), or not at
    all (voiced in a gap between provider tokens). Tokens are ``(text, start, end)``.
    """
    words = draw(st.lists(st.tuples(_pushed_word, _suffix), min_size=1, max_size=25))
    pushed = [w + s for w, s in words]
    rendering: Rendering = []
    voiced_at: list[float] = []
    t = 0.0
    for w, _ in words:
        mode = draw(st.sampled_from(["same", "expanded", "omitted"]))
        if mode == "same":
            tokens = [draw(st.sampled_from([w, w.upper(), w.capitalize()]))]
        elif mode == "expanded":
            tokens = draw(
                st.lists(st.text(alphabet="xyz", min_size=1, max_size=4), min_size=1, max_size=3)
            )
        else:
            tokens = []
        if not tokens:
            # Voiced inside a gap: done at some point before the next token starts.
            t += draw(st.floats(min_value=1, max_value=400))
            voiced_at.append(t)
            continue
        for token in tokens:
            start = t + draw(st.floats(min_value=0, max_value=200))
            t = start + draw(st.floats(min_value=1, max_value=400))
            rendering.append((token, start, t))
        voiced_at.append(t)
    return pushed, rendering, voiced_at


@settings(max_examples=400, deadline=None)
@given(scenario(), st.integers(min_value=1, max_value=4))
def test_checkpoints_never_over_report(
    case: tuple[list[str], Rendering, list[float]], pieces: int
) -> None:
    pushed, rendering, voiced_at = case
    text = " ".join(pushed)
    word_ends: list[int] = []
    offset = 0
    for w in pushed:
        offset += len(w)
        word_ends.append(offset)
        offset += 1

    aligner = WordAligner()
    step = max(1, len(text) // pieces)
    for start in range(0, len(text), step):
        aligner.extend(text[start : start + step])
    cps = aligner.feed([TimedWord(token, end) for token, _, end in rendering])

    for prev, cp in itertools.pairwise(cps):
        assert cp.text_offset > prev.text_offset
        assert cp.audio_offset_ms >= prev.audio_offset_ms
    for cp in cps:
        assert cp.text_offset in word_ends
        covered = [k for k, end in enumerate(word_ends) if end <= cp.text_offset]
        assert all(voiced_at[k] <= cp.audio_offset_ms for k in covered)
