"""Deepgram live-streaming contract tests against a fake server.

Server messages are fixtures built from Deepgram's documented ``/v1/listen`` formats.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from relay.domain.errors import ProviderError, ProviderTimeout
from relay.realtime.audio import MULAW_8K, AudioFrame
from relay.realtime.protocols import (
    EndOfTurn,
    RecognitionEvent,
    RecognizerFailure,
    SpeechStarted,
    TranscriptUpdate,
)
from relay.realtime.speech.deepgram import DeepgramOptions, DeepgramRecognizer
from tests.speech.fakes import (
    TEST_WS,
    FakeProviderServer,
    Peer,
    adapter_tasks,
    approx,
    collect,
    silent_tcp_server,
)

KEY = "dg-test-key-0001"
FRAME = AudioFrame(bytes([0x7F]) * 160, MULAW_8K)  # 20 ms


def recognizer(url: str, **options: Any) -> DeepgramRecognizer:
    return DeepgramRecognizer(
        api_key=KEY,
        model="nova-3",
        language="en-US",
        base_url=url,
        options=DeepgramOptions(**options),
        ws_options=TEST_WS,
    )


def word(text: str, start: float, end: float) -> dict[str, Any]:
    return {"word": text.lower().strip(".,"), "punctuated_word": text, "start": start, "end": end}


def results(
    transcript: str,
    *,
    start: float,
    duration: float,
    is_final: bool,
    speech_final: bool = False,
    from_finalize: bool = False,
    words: list[dict[str, Any]] | None = None,
    confidence: float = 0.9,
) -> dict[str, Any]:
    return {
        "type": "Results",
        "channel_index": [0, 1],
        "duration": duration,
        "start": start,
        "is_final": is_final,
        "speech_final": speech_final,
        "from_finalize": from_finalize,
        "channel": {
            "alternatives": [
                {"transcript": transcript, "confidence": confidence, "words": words or []}
            ]
        },
        "metadata": {
            "request_id": "00000000-0000-0000-0000-000000000000",
            "model_info": {"name": "general-nova-3", "version": "test", "arch": "nova-3"},
            "model_uuid": "00000000-0000-0000-0000-000000000001",
        },
    }


async def serve_then_close(peer: Peer, messages: list[dict[str, Any]]) -> None:
    for message in messages:
        await peer.send_json(message)
    await peer.recv_until(lambda m: m.get("type") == "CloseStream")
    await peer.close(1000)


async def events_until_quiet(stream_events: Any, count: int) -> list[RecognitionEvent]:
    out: list[RecognitionEvent] = []
    async with asyncio.timeout(3):
        async for event in stream_events:
            out.append(event)
            if len(out) == count:
                break
    return out


async def test_handshake_carries_auth_and_documented_query() -> None:
    async def script(peer: Peer) -> None:
        await peer.recv_until(lambda m: m.get("type") == "CloseStream")
        await peer.close(1000)

    async with FakeProviderServer(script) as server:
        async with recognizer(server.url, endpointing_ms=250, utterance_end_ms=1200).open(
            MULAW_8K
        ) as stream:
            for _ in range(3):
                await stream.send_audio(FRAME)
        assert adapter_tasks() == []
    peer = server.peers[0]
    assert peer.path == "/v1/listen"
    assert peer.headers["Authorization"] == f"Token {KEY}"
    assert peer.query == {
        "model": "nova-3",
        "language": "en-US",
        "encoding": "mulaw",
        "sample_rate": "8000",
        "channels": "1",
        "interim_results": "true",
        "endpointing": "250",
        "utterance_end_ms": "1200",
        "vad_events": "true",
        "smart_format": "true",
        "punctuate": "true",
    }
    # 20 ms frames coalesced to 40 ms; the remainder is flushed before CloseStream.
    assert [len(m) if isinstance(m, bytes) else m for m in peer.received] == [
        320,
        160,
        '{"type":"CloseStream"}',
    ]


async def test_finalize_follows_buffered_audio_and_keepalive_covers_silence() -> None:
    async def script(peer: Peer) -> None:
        await peer.recv_until(lambda m: m.get("type") == "CloseStream")
        await peer.close(1000)

    async with (
        FakeProviderServer(script) as server,
        recognizer(server.url, keepalive_after_s=0.1).open(MULAW_8K) as stream,
    ):
        await asyncio.sleep(0.35)
        await stream.send_audio(FRAME)
        await stream.finalize()
    received = server.peers[0].received
    keepalives = [m for m in received if m == '{"type":"KeepAlive"}']
    assert len(keepalives) >= 2
    finalize_at = received.index('{"type":"Finalize"}')
    assert received[finalize_at - 1] == FRAME.data


async def test_segments_accumulate_until_speech_final() -> None:
    script_messages = [
        {"type": "SpeechStarted", "channel": [0, 1], "timestamp": 0.48},
        results("my dish", start=0.0, duration=1.0, is_final=False),
        results("My dishwasher is", start=0.0, duration=1.4, is_final=True, confidence=0.8),
        results("leaking", start=1.4, duration=0.6, is_final=False),
        results("leaking water.", start=1.4, duration=1.0, is_final=True, speech_final=True),
        results("thanks", start=2.6, duration=0.4, is_final=False),
    ]

    async with (
        FakeProviderServer(lambda p: serve_then_close(p, script_messages)) as server,
        recognizer(server.url).open(MULAW_8K) as stream,
    ):
        events = await events_until_quiet(stream.events(), 7)

    prefix = "My dishwasher is"
    full = "My dishwasher is leaking water."
    assert events == [
        SpeechStarted(audio_ms=480),
        TranscriptUpdate("my dish", 0, 0, 1000, 0.9),
        TranscriptUpdate(prefix, len(prefix), 0, 1400, 0.8),
        TranscriptUpdate(f"{prefix} leaking", len(prefix), 0, 2000, 0.9),
        TranscriptUpdate(full, len(full), 0, 2400, 0.9),
        EndOfTurn(audio_ms=2400, turn_text=full, confidence=approx(0.85)),
        TranscriptUpdate("thanks", 0, 2600, 3000, 0.9),
    ]


async def test_utterance_end_closes_turn_when_endpointing_does_not() -> None:
    script_messages = [
        results("The heater", start=0.0, duration=1.0, is_final=True),
        results("is off.", start=1.0, duration=1.0, is_final=True),
        results("and", start=3.2, duration=0.3, is_final=False),
        {"type": "UtteranceEnd", "channel": [0, 1], "last_word_end": 1.9},
        {"type": "UtteranceEnd", "channel": [0, 1], "last_word_end": 1.9},
        results("and the stove", start=3.2, duration=0.8, is_final=True, speech_final=True),
    ]

    async with (
        FakeProviderServer(lambda p: serve_then_close(p, script_messages)) as server,
        recognizer(server.url).open(MULAW_8K) as stream,
    ):
        events = await events_until_quiet(stream.events(), 7)

    texts = [
        (type(e).__name__, getattr(e, "turn_text", None), getattr(e, "final_chars", None))
        for e in events
    ]
    assert texts == [
        ("TranscriptUpdate", "The heater", 10),
        ("TranscriptUpdate", "The heater is off.", 18),
        ("TranscriptUpdate", "The heater is off. and", 18),
        ("EndOfTurn", "The heater is off.", None),
        # The live interim after the gap starts the next turn; the duplicate UtteranceEnd
        # has no finalized words and is ignored.
        ("TranscriptUpdate", "and", 0),
        ("TranscriptUpdate", "and the stove", 13),
        ("EndOfTurn", "and the stove", None),
    ]
    end = events[3]
    assert isinstance(end, EndOfTurn)
    assert end.audio_ms == 1900


async def test_finalize_starts_a_new_turn_and_absorbs_pre_boundary_results() -> None:
    finalize_seen = asyncio.Event()

    async def script(peer: Peer) -> None:
        await peer.send_json(results("I need a plumber", start=0.0, duration=0.9, is_final=False))
        await peer.recv_until(lambda m: m.get("type") == "Finalize")
        finalize_seen.set()
        # Flush response for the committed turn (absorbed), then a result straddling the
        # boundary at 1.0 s whose first word belongs to the committed turn.
        await peer.send_json(
            results("I need a plumber.", start=0.0, duration=1.0, is_final=True, from_finalize=True)
        )
        await peer.send_json(
            results(
                "plumber. Tomorrow",
                start=0.6,
                duration=0.9,
                is_final=False,
                words=[word("plumber.", 0.6, 0.95), word("Tomorrow", 1.1, 1.5)],
            )
        )
        await peer.send_json(results("Tomorrow morning", start=1.0, duration=1.0, is_final=True))
        await peer.recv_until(lambda m: m.get("type") == "CloseStream")
        await peer.close(1000)

    async with (
        FakeProviderServer(script) as server,
        recognizer(server.url).open(MULAW_8K) as stream,
    ):
        for _ in range(50):  # 1.0 s of audio
            await stream.send_audio(FRAME)
        events = stream.events()
        first = await events_until_quiet(events, 1)
        await stream.finalize()
        rest = await events_until_quiet(events, 2)

    assert [e.turn_text for e in first if isinstance(e, TranscriptUpdate)] == ["I need a plumber"]
    assert rest == [
        TranscriptUpdate("Tomorrow", 0, 1100, 1500, 0.9),
        TranscriptUpdate("Tomorrow morning", 16, 1100, 2000, 0.9),
    ]


async def test_provider_error_message_fails_the_stream() -> None:
    async def script(peer: Peer) -> None:
        await peer.send_json(
            {"type": "Error", "variant": "INTERNAL", "description": "transcriber crashed"}
        )
        await peer.drain_until_closed()

    async with (
        FakeProviderServer(script) as server,
        recognizer(server.url).open(MULAW_8K) as stream,
    ):
        events = await collect(stream.events())
        with pytest.raises(ProviderError):
            await stream.send_audio(FRAME)
    assert len(events) == 1
    assert isinstance(events[0], RecognizerFailure)
    assert events[0].error.retryable
    assert events[0].error.provider_code == "INTERNAL"


async def test_abrupt_close_is_a_recognizer_failure() -> None:
    async def script(peer: Peer) -> None:
        await peer.recv()
        peer.abort()

    async with FakeProviderServer(script) as server:
        async with recognizer(server.url).open(MULAW_8K) as stream:
            await stream.send_audio(FRAME)
            await stream.send_audio(FRAME)
            events = await collect(stream.events())
        assert adapter_tasks() == []
    assert len(events) == 1
    failure = events[0]
    assert isinstance(failure, RecognizerFailure)
    assert failure.error.provider == "deepgram"
    assert failure.error.retryable


async def test_undecodable_audio_close_is_not_retryable() -> None:
    async def script(peer: Peer) -> None:
        await peer.recv()
        await peer.close(1008, "DATA-0000")

    async with (
        FakeProviderServer(script) as server,
        recognizer(server.url).open(MULAW_8K) as stream,
    ):
        await stream.send_audio(FRAME)
        await stream.send_audio(FRAME)
        events = await collect(stream.events())
    failure = events[0]
    assert isinstance(failure, RecognizerFailure)
    assert not failure.error.retryable
    assert "DATA-0000" in failure.error.message


async def test_handshake_401_is_not_retryable() -> None:
    async with FakeProviderServer(reject=(401, '{"err_code":"INVALID_AUTH"}')) as server:
        with pytest.raises(ProviderError) as info:
            async with recognizer(server.url).open(MULAW_8K):
                pass
    assert info.value.status == 401
    assert not info.value.retryable
    assert KEY not in str(info.value)


async def test_server_that_never_answers_times_out() -> None:
    async with silent_tcp_server() as url:
        r = DeepgramRecognizer(
            api_key=KEY,
            base_url=url,
            ws_options=TEST_WS.__class__(open_timeout_s=0.2, proxy=None),
        )
        with pytest.raises(ProviderTimeout) as info:
            async with r.open(MULAW_8K):
                pass
    assert info.value.retryable
    assert not info.value.ambiguous
