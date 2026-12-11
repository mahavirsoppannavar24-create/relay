"""AssemblyAI Universal Streaming v3 contract tests against a fake server.

Server messages are fixtures built from AssemblyAI's documented v3 message sequence.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from relay.domain.errors import ProviderError, RateLimited
from relay.realtime.audio import MULAW_8K, AudioFrame
from relay.realtime.protocols import (
    EndOfTurn,
    RecognitionEvent,
    RecognizerFailure,
    SpeechStarted,
    TranscriptUpdate,
)
from relay.realtime.speech.assemblyai import AssemblyAIOptions, AssemblyAIRecognizer
from tests.speech.fakes import TEST_WS, FakeProviderServer, Peer, adapter_tasks, approx, collect

KEY = "aai-test-key-0002"
MODEL = "assemblyai-stt-3-7-realtime-agent"
FRAME = AudioFrame(bytes([0x7F]) * 160, MULAW_8K)  # 20 ms

BEGIN = {
    "type": "Begin",
    "id": "176c3863-f2f7-443a-bc7a-083b133cc0ce",
    "expires_at": 1795709223,
    "configuration": {"model": MODEL, "mode": "balanced"},
}
TERMINATION = {"type": "Termination", "audio_duration_seconds": 1, "session_duration_seconds": 1}


def recognizer(url: str, **options: Any) -> AssemblyAIRecognizer:
    return AssemblyAIRecognizer(
        api_key=KEY,
        speech_model=MODEL,
        base_url=url,
        options=AssemblyAIOptions(**options),
        ws_options=TEST_WS,
    )


def turn(
    order: int, words: list[tuple[str, int, int, bool]], *, end_of_turn: bool = False
) -> dict[str, Any]:
    return {
        "type": "Turn",
        "turn_order": order,
        "turn_is_formatted": True,
        "end_of_turn": end_of_turn,
        "transcript": " ".join(w[0] for w in words),
        "end_of_turn_confidence": 1.0 if end_of_turn else 0.0,
        "words": [
            {"start": s, "end": e, "text": t, "confidence": 0.9, "word_is_final": f}
            for t, s, e, f in words
        ],
        "utterance": " ".join(w[0] for w in words) if end_of_turn else "",
    }


async def terminate(peer: Peer) -> None:
    await peer.recv_until(lambda m: m.get("type") == "Terminate")
    await peer.send_json(TERMINATION)
    await peer.close(1000)


async def take(events: Any, count: int) -> list[RecognitionEvent]:
    out: list[RecognitionEvent] = []
    async with asyncio.timeout(3):
        async for event in events:
            out.append(event)
            if len(out) == count:
                break
    return out


async def test_handshake_chunking_force_endpoint_and_terminate() -> None:
    async def script(peer: Peer) -> None:
        await peer.send_json(BEGIN)
        await terminate(peer)

    async with FakeProviderServer(script) as server:
        r = recognizer(server.url, min_turn_silence_ms=160, max_turn_silence_ms=1200)
        async with r.open(MULAW_8K) as stream:
            for _ in range(6):  # 120 ms
                await stream.send_audio(FRAME)
            await stream.finalize()
        assert adapter_tasks() == []
    peer = server.peers[0]
    assert peer.path == "/v3/ws"
    assert peer.headers["Authorization"] == KEY  # no scheme prefix
    assert peer.query == {
        "speech_model": MODEL,
        "encoding": "pcm_mulaw",
        "sample_rate": "8000",
        "min_turn_silence": "160",
        "max_turn_silence": "1200",
    }
    # 100 ms chunks; the 20 ms remainder is flushed ahead of ForceEndpoint.
    assert [len(m) if isinstance(m, bytes) else m for m in peer.received] == [
        800,
        160,
        '{"type":"ForceEndpoint"}',
        '{"type":"Terminate"}',
    ]


async def test_short_remainder_is_padded_to_the_documented_minimum() -> None:
    async def script(peer: Peer) -> None:
        await peer.send_json(BEGIN)
        await terminate(peer)

    async with (
        FakeProviderServer(script) as server,
        recognizer(server.url).open(MULAW_8K) as stream,
    ):
        await stream.send_audio(AudioFrame(bytes([0x7F]) * 40, MULAW_8K))  # 5 ms
        await stream.finalize()
    audio = server.peers[0].audio_messages()
    assert [len(a) for a in audio] == [160]
    assert audio[0][:40] == bytes([0x7F]) * 40
    assert set(audio[0][40:]) == {0xFF}


async def test_word_is_final_prefix_and_end_of_turn() -> None:
    async def script(peer: Peer) -> None:
        await peer.send_json(BEGIN)
        await peer.send_json({"type": "SpeechStarted", "timestamp": 1216, "confidence": 0.98})
        await peer.send_json(turn(0, [("My", 1216, 1627, True), ("name", 1668, 2490, False)]))
        await peer.send_json(
            turn(
                0,
                [("My", 1216, 1635, True), ("name", 1676, 2515, True), ("is", 2556, 2975, False)],
            )
        )
        final_words = [
            ("My", 1216, 1635, True),
            ("name", 1676, 2515, True),
            ("is", 2556, 2975, True),
            ("Sonny.", 3016, 4155, True),
        ]
        await peer.send_json(turn(0, final_words, end_of_turn=True))
        await peer.send_json(turn(0, final_words, end_of_turn=True))  # superseded duplicate
        await peer.send_json(turn(1, [("Thanks", 5000, 5400, False)]))
        await terminate(peer)

    async with (
        FakeProviderServer(script) as server,
        recognizer(server.url).open(MULAW_8K) as stream,
    ):
        events = await take(stream.events(), 6)

    assert events == [
        SpeechStarted(audio_ms=1216),
        TranscriptUpdate("My name", 2, 1216, 2490, approx(0.9)),
        TranscriptUpdate("My name is", 7, 1216, 2975, approx(0.9)),
        TranscriptUpdate("My name is Sonny.", 17, 1216, 4155, approx(0.9)),
        EndOfTurn(audio_ms=4155, turn_text="My name is Sonny.", confidence=approx(0.9)),
        TranscriptUpdate("Thanks", 0, 5000, 5400, approx(0.9)),
    ]


async def test_finalize_absorbs_the_in_progress_turn() -> None:
    async def script(peer: Peer) -> None:
        await peer.send_json(BEGIN)
        await peer.send_json(turn(3, [("Send", 100, 300, True), ("someone", 350, 700, False)]))
        await peer.recv_until(lambda m: m.get("type") == "ForceEndpoint")
        await peer.send_json(
            turn(3, [("Send", 100, 300, True), ("someone.", 350, 700, True)], end_of_turn=True)
        )
        await peer.send_json(turn(4, [("Today", 1500, 1800, False)]))
        await terminate(peer)

    async with (
        FakeProviderServer(script) as server,
        recognizer(server.url).open(MULAW_8K) as stream,
    ):
        events = stream.events()
        first = await take(events, 1)
        await stream.finalize()
        rest = await take(events, 1)
    assert [e.turn_text for e in first if isinstance(e, TranscriptUpdate)] == ["Send someone"]
    assert rest == [TranscriptUpdate("Today", 0, 1500, 1800, approx(0.9))]


@pytest.mark.parametrize(
    ("text", "expected_type", "retryable"),
    [
        ("Unauthorized Connection: Invalid API key", ProviderError, False),
        ("Unauthorized Connection: Too many concurrent sessions", RateLimited, True),
    ],
)
async def test_auth_and_quota_failures_surface_at_open(
    text: str, expected_type: type[ProviderError], retryable: bool
) -> None:
    async def script(peer: Peer) -> None:
        await peer.send_json({"type": "Error", "error_code": 1008, "error": text})
        await peer.close(1008, "See Error message for details")

    async with FakeProviderServer(script) as server:
        with pytest.raises(ProviderError) as info:
            async with recognizer(server.url).open(MULAW_8K):
                pass
    assert type(info.value) is expected_type
    assert info.value.retryable is retryable
    assert info.value.provider_code == "1008"
    assert KEY not in str(info.value)


async def test_missing_begin_times_out_at_open() -> None:
    async def script(peer: Peer) -> None:
        await peer.drain_until_closed()

    fast = TEST_WS.__class__(open_timeout_s=0.3, close_timeout_s=0.3, proxy=None)
    async with FakeProviderServer(script) as server:
        r = AssemblyAIRecognizer(api_key=KEY, base_url=server.url, ws_options=fast)
        with pytest.raises(ProviderError, match="no Begin"):
            async with r.open(MULAW_8K):
                pass
        assert adapter_tasks() == []


async def test_session_error_after_begin_and_abrupt_close() -> None:
    async def script(peer: Peer) -> None:
        await peer.send_json(BEGIN)
        await peer.recv()
        peer.abort()

    async with FakeProviderServer(script) as server:
        async with recognizer(server.url).open(MULAW_8K) as stream:
            for _ in range(5):
                await stream.send_audio(FRAME)
            events = await collect(stream.events())
            with pytest.raises(ProviderError):
                await stream.send_audio(FRAME)
        assert adapter_tasks() == []
    assert len(events) == 1
    assert isinstance(events[0], RecognizerFailure)
    assert events[0].error.retryable


async def test_chunk_duration_violation_is_not_retryable() -> None:
    async def script(peer: Peer) -> None:
        await peer.send_json(BEGIN)
        await peer.recv()
        await peer.send_json(
            {
                "type": "Error",
                "error_code": 3007,
                "error": "Input duration violation: 5 ms. Expected between 20 and 1000 ms",
            }
        )
        await peer.close(3007)

    async with (
        FakeProviderServer(script) as server,
        recognizer(server.url).open(MULAW_8K) as stream,
    ):
        for _ in range(5):
            await stream.send_audio(FRAME)
        events = await collect(stream.events())
    failure = events[0]
    assert isinstance(failure, RecognizerFailure)
    assert not failure.error.retryable
    assert failure.error.provider_code == "3007"
