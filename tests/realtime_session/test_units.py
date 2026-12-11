"""Pure building blocks of the voice engine: endpointing, barge-in classification, clause
chunking, mark placement/reconciliation and history maintenance. No event loop needed except
where a task stands in for a pending side-effecting tool."""

from __future__ import annotations

import asyncio

import pytest
from hypothesis import given
from hypothesis import strategies as st

from relay.dialogue.types import (
    HistoryInvalid,
    Message,
    TextPart,
    ToolCall,
    ToolResult,
    ToolResultPart,
    ToolUsePart,
    validate_history,
)
from relay.realtime.contracts import (
    BargeInConfig,
    ChunkingConfig,
    EndpointingConfig,
    EndpointReason,
)
from relay.realtime.protocols import EndOfTurn, TextCheckpoint, TranscriptUpdate
from relay.realtime.session.barge_in import (
    BargeInCandidate,
    Verdict,
    compact,
    content_words,
    echo_ratio,
    evaluate,
    words,
)
from relay.realtime.session.chunker import ClauseChunker
from relay.realtime.session.endpointing import TurnAccumulator, decide
from relay.realtime.session.history import ConversationHistory
from relay.realtime.session.marks import MarkLedger, MarkPlacer, word_aligned_prefix
from tests.testkit.virtual_time import run_virtual


def _update(text: str, *, final: bool = False) -> TranscriptUpdate:
    return TranscriptUpdate(text, len(text) if final else 0, 0, 0, 0.9)


# --- endpointing -------------------------------------------------------------------------------


def test_silence_complete_needs_final_text_with_terminal_punctuation() -> None:
    cfg = EndpointingConfig(mode="silence", min_silence_ms=400, max_silence_ms=1000)
    acc = TurnAccumulator()
    acc.on_update(_update("my sink is leaking."), now=1.0)
    decision = decide(acc, 1.5, cfg)
    assert decision.reason is None  # not final yet: only the max-silence rule applies
    assert decision.wake_at == pytest.approx(2.0)
    acc.on_update(_update("my sink is leaking.", final=True), now=1.6)
    # Finalisation without a text change is not caller activity: silence still runs from 1.0.
    assert decide(acc, 1.6, cfg).reason is EndpointReason.SILENCE_COMPLETE


def test_silence_max_commits_unpunctuated_text() -> None:
    cfg = EndpointingConfig(mode="silence", min_silence_ms=400, max_silence_ms=1000)
    acc = TurnAccumulator()
    acc.on_update(_update("my sink is", final=True), now=1.0)
    assert decide(acc, 1.9, cfg).wake_at == pytest.approx(2.0)
    assert decide(acc, 2.0, cfg).reason is EndpointReason.SILENCE_MAX


def test_provider_mode_waits_grace_and_ignores_silence() -> None:
    cfg = EndpointingConfig(mode="provider", provider_grace_ms=120, max_silence_ms=300)
    acc = TurnAccumulator()
    acc.on_update(_update("hello there.", final=True), now=1.0)
    assert decide(acc, 5.0, cfg).reason is None  # silence rules are off in provider mode
    acc.on_end_of_turn(EndOfTurn(0, "hello there.", 0.9), now=5.0, track_provider=True)
    assert decide(acc, 5.05, cfg).wake_at == pytest.approx(5.12)
    assert decide(acc, 5.12, cfg).reason is EndpointReason.PROVIDER


def test_trailing_final_segment_within_grace_is_part_of_the_turn() -> None:
    cfg = EndpointingConfig(mode="hybrid", provider_grace_ms=120)
    acc = TurnAccumulator()
    acc.on_end_of_turn(EndOfTurn(0, "the fridge", 0.9), now=2.0, track_provider=True)
    acc.on_update(_update("is warm.", final=True), now=2.05)
    assert decide(acc, 2.12, cfg).reason is EndpointReason.PROVIDER
    assert acc.text == "the fridge is warm."


def test_caller_resuming_during_grace_withdraws_provider_endpoint() -> None:
    cfg = EndpointingConfig(mode="hybrid", provider_grace_ms=120, max_silence_ms=1000)
    acc = TurnAccumulator()
    acc.on_update(_update("the fridge", final=True), now=1.9)
    acc.on_end_of_turn(EndOfTurn(0, "the fridge", 0.9), now=2.0, track_provider=True)
    acc.on_update(_update("and also the"), now=2.05)  # interim: the caller kept talking
    decision = decide(acc, 2.12, cfg)
    assert decision.reason is None
    assert decision.withdraw_provider_end


def test_committed_prefix_is_not_committed_twice() -> None:
    acc = TurnAccumulator()
    acc.on_update(_update("first part.", final=True), now=1.0)
    assert acc.take() == "first part."
    # Same provider turn continues with the already-committed prefix.
    acc.on_update(_update("first part. second part", final=False), now=2.0)
    assert acc.text == "second part"
    acc.on_end_of_turn(EndOfTurn(0, "first part. second part.", 0.9), now=2.5, track_provider=True)
    assert acc.text == "second part."
    assert acc.take() == "second part."
    acc.on_end_of_turn(EndOfTurn(0, "", None), now=3.0, track_provider=True)
    assert acc.text == ""


def test_provider_reset_after_reconnect_keeps_accumulated_text() -> None:
    acc = TurnAccumulator()
    acc.on_update(_update("my heater", final=True), now=1.0)
    acc.on_provider_reset()
    acc.on_update(_update("is broken"), now=1.5)
    assert acc.text == "my heater is broken"


# --- barge-in --------------------------------------------------------------------------------


def test_word_normalisation() -> None:
    assert words("Uh-huh, OK!  I'm here") == ["uh", "huh", "ok", "im", "here"]
    assert compact(" Hello,   World. ") == "helloworld"


def test_backchannel_phrases_are_removed_longest_first() -> None:
    cfg = BargeInConfig()
    assert content_words(words("uh huh yeah okay"), cfg.backchannels) == []
    assert content_words(words("mm hmm wait a second"), cfg.backchannels) == ["wait", "a", "second"]
    assert content_words(words("I see the problem"), cfg.backchannels) == ["the", "problem"]


def test_echo_ratio_is_token_overlap_of_caller_words() -> None:
    playing = "Your technician will arrive tomorrow between nine and noon."
    assert echo_ratio(words("arrive tomorrow between nine"), playing) == 1.0
    assert echo_ratio(words("no that is wrong"), playing) == 0.0
    assert echo_ratio(words("tomorrow is wrong"), playing) == pytest.approx(1 / 3)


def test_barge_in_requires_duration_words_and_non_echo() -> None:
    cfg = BargeInConfig(min_speech_ms=300, min_words=2, echo_similarity=0.8)
    playing = "I will now read the full list of options."
    cand = BargeInCandidate(started_at=1.0, text="wait")
    assert evaluate(cand, 1.5, playing, cfg).verdict is Verdict.PENDING
    cand.text = "wait stop"
    early = evaluate(cand, 1.2, playing, cfg)
    assert early.verdict is Verdict.PENDING
    assert early.wake_at == pytest.approx(1.3)
    assert evaluate(cand, 1.3, playing, cfg).verdict is Verdict.CONFIRM
    cand.text = "uh huh yeah"
    assert evaluate(cand, 2.0, playing, cfg).verdict is Verdict.BACKCHANNEL
    cand.text = "the full list of options"
    assert evaluate(cand, 2.0, playing, cfg).verdict is Verdict.ECHO


# --- chunker -------------------------------------------------------------------------------


def test_chunker_respects_first_and_subsequent_minimums() -> None:
    chunker = ClauseChunker(ChunkingConfig(first_chunk_min_chars=8, min_chunk_chars=25))
    out: list[str] = []
    text = "Hi, sure. I can help with that, of course. Tell me more."
    for piece in text.split(" "):
        out += chunker.push(piece + " ")
    rest = chunker.flush()
    assert rest is not None
    out.append(rest)
    assert "".join(out) == text + " "
    assert out[0] == "Hi, sure. "
    assert out[1] == "I can help with that, of course. "


def test_chunker_forces_split_beyond_max() -> None:
    chunker = ClauseChunker(ChunkingConfig(first_chunk_min_chars=5, max_chunk_chars=20))
    out = chunker.push("one two three four five six seven eight")
    assert out == ["one two three four five "]
    assert chunker.flush() == "six seven eight"


def test_chunker_does_not_split_inside_numbers() -> None:
    chunker = ClauseChunker(ChunkingConfig(first_chunk_min_chars=1))
    assert chunker.push("It costs 3.50 dollars") == []


@given(st.lists(st.text(alphabet="ab ,.?", min_size=1, max_size=12), max_size=40))
def test_chunker_output_concatenates_to_input(pieces: list[str]) -> None:
    chunker = ClauseChunker(ChunkingConfig(first_chunk_min_chars=3, min_chunk_chars=6))
    out: list[str] = []
    for piece in pieces:
        out += chunker.push(piece)
    rest = chunker.flush()
    assert "".join(out) + (rest or "") == "".join(pieces)


# --- marks -----------------------------------------------------------------------------------


def test_marks_follow_the_frame_completing_a_checkpoint_at_most_every_interval() -> None:
    ledger = MarkLedger()
    ledger.open(3)
    placer = MarkPlacer(ledger, 3, min_interval_ms=100, frame_ms=20)
    placer.add((TextCheckpoint(50, 4), TextCheckpoint(90, 8), TextCheckpoint(130, 12)))
    placed = [placer.frame_queued() for _ in range(7)]
    names = [(i, m.name, m.text_offset) for i, m in enumerate(placed) if m is not None]
    # 50 ms and 90 ms are within the first interval; 130 ms completes in frame 6 (120-140 ms).
    assert names == [(6, "u3.0", 12)]
    final = placer.final(text_length=15)
    assert (final.name, final.text_offset, final.final) == ("u3.1", 15, True)


def test_heard_offset_uses_last_echo_before_clear() -> None:
    ledger = MarkLedger()
    ledger.open(0)
    placer = MarkPlacer(ledger, 0, min_interval_ms=0, frame_ms=20)
    placer.add((TextCheckpoint(20, 3), TextCheckpoint(40, 7), TextCheckpoint(60, 11)))
    marks = [placer.frame_queued() for _ in range(3)]
    for m in marks:
        assert m is not None
        ledger.on_sent(m.name)
    ledger.on_echo("u0.0")
    assert ledger.heard_offset(0) == 3
    ledger.note_clear_sent([0], at=1.0)
    ledger.on_echo("u0.1")  # flushed by clear: ambiguous, never counted
    ledger.on_echo("u0.2")
    assert ledger.heard_offset(0) == 3
    assert ledger.outstanding(0) == 0
    assert not ledger.played(0)


def test_word_alignment_never_splits_a_word() -> None:
    assert word_aligned_prefix("hello there world", 8) == "hello"
    assert word_aligned_prefix("hello there world", 11) == "hello there"
    assert word_aligned_prefix("hello there world", 12) == "hello there"
    assert word_aligned_prefix("hello", 2) == ""
    assert word_aligned_prefix("hello", 99) == "hello"


# --- history ------------------------------------------------------------------------------


def _call(call_id: str, name: str = "lookup") -> ToolCall:
    return ToolCall(call_id, name, {"q": 1})


def test_history_merges_consecutive_user_turns_and_notes_orphan_speech() -> None:
    history = ConversationHistory(())
    history.add_assistant([TextPart("Hello, how can I help?")], [])
    assert history.notes == ["Hello, how can I help?"]
    history.add_user_text("my sink")
    history.add_user_text("is leaking")
    snap = history.snapshot()
    assert snap == (Message("user", (TextPart("my sink is leaking"),)),)


def test_pending_side_effect_result_leads_next_user_message() -> None:
    async def main() -> tuple[Message, ...]:
        history = ConversationHistory((Message.user_text("hi"),))
        result = ToolResult("c1", "created WO-1")

        async def tool() -> ToolResult:
            await asyncio.sleep(1)
            return result

        task = asyncio.create_task(tool())
        history.add_assistant(
            [TextPart("Creating it"), ToolUsePart("c1", "create", {})], [("c1", task)]
        )
        history.add_user_text("thanks")
        assert history.has_unresolved()
        with pytest.raises(RuntimeError):
            history.snapshot()
        await history.settle()
        return history.snapshot()

    snap = run_virtual(main)
    validate_history(snap)
    assert snap[-1].parts == (ToolResultPart("c1", "created WO-1"), TextPart("thanks"))


def test_assistant_after_dangling_tool_use_inserts_result_only_user_message() -> None:
    history = ConversationHistory((Message.user_text("hi"),))
    history.add_assistant([ToolUsePart("c1", "create", {})], [("c1", ToolResult("c1", "ok"))])
    history.add_assistant([TextPart("Goodbye.")], [])
    snap = history.snapshot()
    validate_history(snap)
    assert [m.role for m in snap] == ["user", "assistant", "user", "assistant"]


def test_preview_does_not_mutate() -> None:
    history = ConversationHistory((Message.user_text("hi"), Message.assistant_text("hello")))
    preview = history.preview_with_user("question")
    assert preview[-1] == Message.user_text("question")
    assert len(history.snapshot()) == 2


def test_invalid_initial_history_is_rejected() -> None:
    with pytest.raises(HistoryInvalid):
        ConversationHistory((Message.assistant_text("hello"),))
