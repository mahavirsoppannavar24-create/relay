"""The scripted doubles are shared test infrastructure; their semantics are tested here so
every package can rely on them."""

from __future__ import annotations

import asyncio
import contextlib

import pytest

from relay.dialogue.protocols import DialogueModel, ToolExecutor
from relay.dialogue.types import (
    DialoguePurpose,
    DialogueRequest,
    Message,
    ResponseComplete,
    TextDelta,
)
from relay.domain.errors import TransportClosed
from relay.realtime.audio import MULAW_8K, AudioFrame
from relay.realtime.contracts import SessionObserver
from relay.realtime.protocols import (
    EndOfTurn,
    MarkAcknowledged,
    MediaTransport,
    SpeechRecognizer,
    SpeechStarted,
    SpeechSynthesizer,
    StopReason,
    StreamStopped,
    TranscriptUpdate,
)
from tests.testkit.realtime import (
    RecordingObserver,
    RecordingToolExecutor,
    ScriptedCarrier,
    ScriptedDialogueModel,
    ScriptedRecognizer,
    ScriptedSynthesizer,
    read_tag,
    tag_frame,
    text_response,
)
from tests.testkit.virtual_time import now, run_virtual


def _frame(seq: int, idx: int) -> AudioFrame:
    return AudioFrame(tag_frame(seq, idx), MULAW_8K)


def test_tag_roundtrip() -> None:
    assert read_tag(tag_frame(3, 41)) == (3, 41)
    assert read_tag(b"\xff" * 160) is None


def test_carrier_plays_in_real_time_and_echoes_marks_after_playback() -> None:
    carrier = ScriptedCarrier(downlink_latency_ms=40, uplink_latency_ms=40, inbound_audio=False)

    async def main() -> list[tuple[float, str]]:
        acks: list[tuple[float, str]] = []

        async def reader() -> None:
            async for event in carrier.events():
                if isinstance(event, MarkAcknowledged):
                    acks.append((now(), event.name))

        async with asyncio.TaskGroup() as tg:
            tg.create_task(reader())
            for i in range(5):
                await carrier.send_audio(_frame(0, i))
            await carrier.send_mark("m1")
            await asyncio.sleep(0.3)
            await carrier.hangup()
        await carrier.close()
        return acks

    acks = run_virtual(main)
    # downlink 40 ms + 5 frames x 20 ms playback + uplink 40 ms
    assert [name for _, name in acks] == ["m1"]
    assert acks[0][0] == pytest.approx(0.04 + 0.1 + 0.04)
    assert carrier.heard_ms(0) == pytest.approx(100.0)
    assert [e.flushed for e in carrier.mark_echoes] == [False]


def test_clear_flushes_buffer_and_echoes_pending_marks() -> None:
    carrier = ScriptedCarrier(downlink_latency_ms=40, uplink_latency_ms=40, inbound_audio=False)

    async def main() -> list[str]:
        acks: list[str] = []
        events = carrier.events()
        await anext(events)
        for i in range(50):  # 1 s of audio
            await carrier.send_audio(_frame(0, i))
            if i % 10 == 9:
                await carrier.send_mark(f"m{i}")
        await asyncio.sleep(0.25)
        await carrier.clear()
        await asyncio.sleep(0.2)
        await carrier.hangup()
        await asyncio.sleep(0.1)
        with pytest.raises(TransportClosed):
            await carrier.send_audio(_frame(0, 99))
        async for event in events:
            if isinstance(event, MarkAcknowledged):
                acks.append(event.name)
        await carrier.close()
        return acks

    acks = run_virtual(main)
    # Playback starts at 0.04 s; clear sent at 0.25 s applies at 0.29 s => 250 ms played.
    assert carrier.heard_ms(0) == pytest.approx(250.0)
    assert acks == ["m9", "m19", "m29", "m39", "m49"]
    flushed = {e.name: e.flushed for e in carrier.mark_echoes}
    assert flushed == {"m9": False, "m19": True, "m29": True, "m39": True, "m49": True}
    assert len(carrier.dropped_frames) == 50 - 13  # frames 0-11 played, 12 cut short


def test_caller_hangup_ends_event_stream() -> None:
    carrier = ScriptedCarrier(hangup_at_s=1.0)

    async def main() -> tuple[int, StreamStopped]:
        inbound = 0
        last = None
        async for event in carrier.events():
            last = event
            inbound += type(event).__name__ == "InboundAudio"
        assert isinstance(last, StreamStopped)
        await carrier.close()
        return inbound, last

    inbound, stopped = run_virtual(main)
    assert stopped.reason is StopReason.CALLER_HANGUP
    assert 45 <= inbound <= 50


def test_recognizer_emits_on_schedule() -> None:
    recognizer = ScriptedRecognizer(
        [
            (0.5, SpeechStarted(audio_ms=500)),
            (1.0, TranscriptUpdate("hello", 0, 500, 1000, None)),
            (1.4, EndOfTurn(1400, "hello", 0.9)),
        ]
    )

    async def main() -> list[tuple[float, str]]:
        seen: list[tuple[float, str]] = []
        async with (
            recognizer.open(MULAW_8K) as stream,
            contextlib.aclosing(stream.events()) as events,
        ):
            async for event in events:
                seen.append((now(), type(event).__name__))
                if isinstance(event, EndOfTurn):
                    break
        return seen

    seen = run_virtual(main)
    assert [name for _, name in seen] == ["SpeechStarted", "TranscriptUpdate", "EndOfTurn"]
    assert [at for at, _ in seen] == pytest.approx([0.5, 1.0, 1.4])


def test_synthesizer_timing_checkpoints_and_ground_truth() -> None:
    synth = ScriptedSynthesizer(
        ms_per_char=50, first_audio_ms=100, chunk_ms=100, realtime_factor=4.0
    )

    async def main() -> tuple[float, int, list[tuple[int, int]], bool]:
        async with synth.connect(MULAW_8K) as conn:
            stream = await conn.start("u1")
            await stream.push_text("hi there")
            await stream.end_input()
            first_at = None
            total = 0
            checkpoints: list[tuple[int, int]] = []
            last = False
            async for chunk in stream.chunks():
                first_at = first_at if first_at is not None else now()
                total += len(chunk.audio)
                checkpoints += [(c.audio_offset_ms, c.text_offset) for c in chunk.checkpoints]
                last = chunk.is_last
            assert first_at is not None
            return first_at, total, checkpoints, last

    first_at, total, checkpoints, last = run_virtual(main)
    assert first_at == pytest.approx(0.1 + 0.1 / 4.0)
    assert total == MULAW_8K.bytes_for_ms(400)  # 8 chars x 50 ms
    assert checkpoints == [(100, 2), (400, 8)]
    assert last
    assert synth.voiced_text(0, 260) == "hi th"


def test_synthesizer_cancel_stops_audio() -> None:
    synth = ScriptedSynthesizer()

    async def main() -> int:
        async with synth.connect(MULAW_8K) as conn:
            stream = await conn.start("u1")
            await stream.push_text("a long sentence that would take a while to speak")
            chunks = 0
            async for _ in stream.chunks():
                chunks += 1
                if chunks == 2:
                    await stream.cancel()
            return chunks

    assert run_virtual(main) == 2
    assert synth.utterances[0].cancelled_at is not None


def test_dialogue_model_records_cancellation() -> None:
    model = ScriptedDialogueModel([text_response("one two three four")])
    request = DialogueRequest(
        purpose=DialoguePurpose.VOICE, system="s", messages=(Message.user_text("hi"),)
    )

    async def main() -> list[object]:
        got: list[object] = []
        async with model.stream(request) as events:
            async for event in events:
                got.append(event)
                if len(got) == 2:
                    break
        return got

    got = run_virtual(main)
    assert [type(e) for e in got] == [TextDelta, TextDelta]
    assert model.streams[0].cancelled
    assert not any(isinstance(e, ResponseComplete) for e in got)


def test_doubles_satisfy_the_protocols() -> None:
    """Checked statically by mypy: the doubles are drop-in implementations."""
    transport: MediaTransport = ScriptedCarrier()
    recognizer: SpeechRecognizer = ScriptedRecognizer([])
    synthesizer: SpeechSynthesizer = ScriptedSynthesizer()
    model: DialogueModel = ScriptedDialogueModel([])
    tools: ToolExecutor = RecordingToolExecutor([])
    observer: SessionObserver = RecordingObserver()
    assert all([transport, recognizer, synthesizer, model, tools, observer])
