"""ElevenLabs multi-context WebSocket contract tests against a fake server.

Server messages are fixtures built from the documented multi-stream-input AsyncAPI schema
(``audio``, ``alignment``/``normalizedAlignment`` with chunk-relative times, ``contextId``,
``isFinal``).
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from relay.domain.errors import ProviderError
from relay.realtime.audio import MULAW_8K, mulaw_encode
from relay.realtime.protocols import SynthesisChunk, TextCheckpoint
from relay.realtime.speech.elevenlabs import ElevenLabsOptions, ElevenLabsSynthesizer
from tests.speech.fakes import (
    TEST_WS,
    FakeProviderServer,
    Peer,
    adapter_tasks,
    b64,
    char_alignment,
    collect,
)

KEY = "el-test-key-0003"


def synthesizer(url: str, **options: Any) -> ElevenLabsSynthesizer:
    return ElevenLabsSynthesizer(
        api_key=KEY,
        voice_id="voice-1",
        model_id="eleven_flash_v2_5",
        base_url=url,
        options=ElevenLabsOptions(**options),
        ws_options=TEST_WS,
    )


def audio_message(
    context: str, data: bytes, alignment: dict[str, Any] | None = None
) -> dict[str, Any]:
    message: dict[str, Any] = {"audio": b64(data), "contextId": context}
    if alignment is not None:
        message["alignment"] = alignment
    return message


def final(context: str) -> dict[str, Any]:
    return {"isFinal": True, "contextId": context}


def is_close(context: str) -> Any:
    return lambda m: m.get("context_id") == context and m.get("close_context") is True


async def test_handshake_outbound_messages_and_word_checkpoints() -> None:
    text = "Sure, I can help. "

    async def script(peer: Peer) -> None:
        await peer.recv_until(is_close("u1"))
        # 400 ms of audio per chunk (3200 bytes); alignment times restart in every chunk.
        await peer.send_json(audio_message("u1", b"\x01" * 3200, char_alignment("Sure, I ", 0, 50)))
        await peer.send_json(
            audio_message("u1", b"\x02" * 3200, char_alignment("can help. ", 0, 40))
        )
        await peer.send_json(final("u1"))
        await peer.recv_until(lambda m: m.get("close_socket") is True)

    async with FakeProviderServer(script) as server:
        async with synthesizer(server.url).connect(MULAW_8K) as connection:
            stream = await connection.start("u1")
            assert stream.utterance_id == "u1"
            await stream.push_text(text)
            await stream.end_input()
            chunks = await collect(stream.chunks())
        assert adapter_tasks() == []

    peer = server.peers[0]
    assert peer.path == "/v1/text-to-speech/voice-1/multi-stream-input"
    assert peer.headers["xi-api-key"] == KEY
    assert peer.query == {
        "model_id": "eleven_flash_v2_5",
        "output_format": "ulaw_8000",
        "sync_alignment": "true",
        "inactivity_timeout": "180",
    }
    assert peer.json_messages() == [
        {"text": text, "context_id": "u1", "flush": True},
        {"context_id": "u1", "text": "", "flush": True},
        {"context_id": "u1", "close_context": True},
        {"close_socket": True},
    ]
    assert b"".join(c.audio for c in chunks) == b"\x01" * 3200 + b"\x02" * 3200
    assert [c.is_last for c in chunks] == [False, False, True]
    checkpoints = [cp for c in chunks for cp in c.checkpoints]
    assert checkpoints == [
        TextCheckpoint(250, len("Sure,")),  # 5 chars x 50 ms
        TextCheckpoint(350, len("Sure, I")),
        TextCheckpoint(400 + 120, len("Sure, I can")),  # second chunk starts at 400 ms
        TextCheckpoint(400 + 360, len("Sure, I can help.")),
        TextCheckpoint(800, len(text)),  # final: all text by the end of the audio
    ]


async def test_normalized_alignment_maps_numbers_back_to_pushed_text() -> None:
    async def script(peer: Peer) -> None:
        await peer.recv_until(is_close("u1"))
        spoken = "Unit twenty five is ready. "
        await peer.send_json(
            {
                "audio": b64(b"\x05" * 1600),
                "normalizedAlignment": char_alignment(spoken, 0, 10),
                "contextId": "u1",
            }
        )
        await peer.send_json(final("u1"))
        await peer.drain_until_closed()

    async with (
        FakeProviderServer(script) as server,
        synthesizer(server.url).connect(MULAW_8K) as connection,
    ):
        stream = await connection.start("u1")
        await stream.push_text("Unit 25 is ready.")
        await stream.end_input()
        chunks = await collect(stream.chunks())
    cps = [cp for c in chunks for cp in c.checkpoints]
    assert [cp.text_offset for cp in cps] == [4, 7, 10, 17]
    assert cps[1] == TextCheckpoint(160, 7)  # "25" ends where "five" ends (16 chars x 10 ms)


async def test_interleaved_contexts_are_demultiplexed() -> None:
    async def script(peer: Peer) -> None:
        await peer.recv_until(is_close("u2"))
        for i in range(4):
            await peer.send_json(audio_message("u1", bytes([0x10 + i]) * 160))
            await peer.send_json(audio_message("u2", bytes([0x20 + i]) * 160))
        await peer.send_json(final("u2"))
        await peer.send_json(final("u1"))
        await peer.drain_until_closed()

    async with (
        FakeProviderServer(script) as server,
        synthesizer(server.url).connect(MULAW_8K) as connection,
    ):
        first = await connection.start("u1")
        second = await connection.start("u2")
        for stream in (first, second):
            await stream.push_text("Hello there. ")
            await stream.end_input()
        a, b = await asyncio.gather(collect(first.chunks()), collect(second.chunks()))
    assert b"".join(c.audio for c in a) == b"".join(bytes([0x10 + i]) * 160 for i in range(4))
    assert b"".join(c.audio for c in b) == b"".join(bytes([0x20 + i]) * 160 for i in range(4))
    assert a[-1].is_last
    assert b[-1].is_last


async def test_no_chunk_after_cancel_even_if_provider_keeps_sending() -> None:
    first_read = asyncio.Event()

    async def script(peer: Peer) -> None:
        await peer.recv_json()
        await peer.send_json(audio_message("u1", b"\x01" * 160))
        await first_read.wait()
        await peer.recv_until(is_close("u1"))
        # Already in flight when the provider processed close_context.
        await peer.send_json(audio_message("u1", b"\x02" * 160))
        await peer.send_json(final("u1"))
        await peer.drain_until_closed()

    async with (
        FakeProviderServer(script) as server,
        synthesizer(server.url).connect(MULAW_8K) as connection,
    ):
        stream = await connection.start("u1")
        await stream.push_text("This will be interrupted. ")
        chunks = stream.chunks()
        got = await anext(chunks)
        first_read.set()
        await stream.cancel()
        after = await collect(chunks)
        await asyncio.sleep(0.1)  # let the late audio arrive and be dropped
        assert await collect(chunks) == []
        with pytest.raises(ProviderError):
            await stream.push_text("more")
    assert got.audio == b"\x01" * 160
    assert after == []
    assert {"context_id": "u1", "close_context": True} in server.peers[0].json_messages()


async def test_cancel_releases_a_reader_blocked_on_a_full_stream() -> None:
    async def script(peer: Peer) -> None:
        await peer.recv_until(lambda m: m.get("context_id") == "u2")
        for i in range(6):
            await peer.send_json(audio_message("u1", bytes([i]) * 160))
        await peer.send_json(audio_message("u2", b"\x99" * 160))
        await peer.drain_until_closed()

    async with (
        FakeProviderServer(script) as server,
        synthesizer(server.url, chunk_capacity=2).connect(MULAW_8K) as connection,
    ):
        stalled = await connection.start("u1")
        live = await connection.start("u2")
        await stalled.push_text("A long answer nobody reads. ")
        await live.push_text("Sorry, go ahead. ")
        pending = asyncio.ensure_future(anext(live.chunks()))
        await asyncio.sleep(0.2)
        assert not pending.done()  # head-of-line: u1's full queue holds the reader
        await stalled.cancel()
        got: SynthesisChunk = await asyncio.wait_for(pending, 2)
    assert got.audio == b"\x99" * 160


async def test_pcm_output_is_encoded_to_mulaw_locally() -> None:
    pcm = bytes(range(256)) * 4  # 1024 bytes = 512 samples

    async def script(peer: Peer) -> None:
        await peer.recv_until(is_close("u1"))
        # Split on an odd byte boundary: samples straddle chunks.
        await peer.send_json(audio_message("u1", pcm[:301]))
        await peer.send_json(audio_message("u1", pcm[301:]))
        await peer.send_json(final("u1"))
        await peer.drain_until_closed()

    async with (
        FakeProviderServer(script) as server,
        synthesizer(server.url, mulaw_source="pcm_8000").connect(MULAW_8K) as connection,
    ):
        stream = await connection.start("u1")
        await stream.push_text("Hi. ")
        await stream.end_input()
        chunks = await collect(stream.chunks())
    assert server.peers[0].query["output_format"] == "pcm_8000"
    assert b"".join(c.audio for c in chunks) == mulaw_encode(pcm)
    assert chunks[-1].checkpoints[-1] == TextCheckpoint(64, 4)  # 512 samples = 64 ms


async def test_open_context_gets_keepalives_while_waiting_for_text() -> None:
    async def script(peer: Peer) -> None:
        await peer.recv_until(lambda m: m == {"context_id": "u1", "text": ""}, timeout_s=3)
        await peer.drain_until_closed()

    async with FakeProviderServer(script) as server:
        options = {"inactivity_timeout_s": 2, "keepalive_interval_s": 0.15}
        async with synthesizer(server.url, **options).connect(MULAW_8K) as connection:
            stream = await connection.start("u1")
            await stream.push_text("Let me look that up. ")
            await asyncio.sleep(0.5)
    assert {"context_id": "u1", "text": ""} in server.peers[0].json_messages()


async def test_idle_close_reopens_on_next_utterance() -> None:
    async def script(peer: Peer) -> None:
        context = (await peer.recv_json())["context_id"]
        await peer.recv_until(is_close(context))
        await peer.send_json(audio_message(context, b"\x01" * 160))
        await peer.send_json(final(context))
        if context == "u1":
            await peer.close(1000, "inactivity timeout")  # provider closes the idle socket
        else:
            await peer.drain_until_closed()

    async with (
        FakeProviderServer(script) as server,
        synthesizer(server.url).connect(MULAW_8K) as connection,
    ):
        for utterance in ("u1", "u2"):
            stream = await connection.start(utterance)
            await stream.push_text("Okay. ")
            await stream.end_input()
            chunks = await collect(stream.chunks())
            assert chunks[-1].is_last
            await asyncio.sleep(0.05)
    assert len(server.peers) == 2


async def test_close_during_an_utterance_fails_it_with_a_typed_error() -> None:
    async def script(peer: Peer) -> None:
        await peer.recv_json()
        await peer.send_json(audio_message("u1", b"\x01" * 160))
        await peer.close(1011, "internal error")

    async with (
        FakeProviderServer(script) as server,
        synthesizer(server.url).connect(MULAW_8K) as connection,
    ):
        stream = await connection.start("u1")
        await stream.push_text("Hello. ")
        chunks = stream.chunks()
        assert (await anext(chunks)).audio == b"\x01" * 160
        with pytest.raises(ProviderError) as info:
            await anext(chunks)
    assert info.value.retryable
    assert info.value.provider_code == "1011"


async def test_reused_utterance_id_gets_a_fresh_context() -> None:
    async def script(peer: Peer) -> None:
        await peer.drain_until_closed()

    async with (
        FakeProviderServer(script) as server,
        synthesizer(server.url).connect(MULAW_8K) as connection,
    ):
        first = await connection.start("u1")
        await first.push_text("One. ")
        await first.cancel()
        second = await connection.start("u1")
        await second.push_text("Two. ")
        await asyncio.sleep(0.05)
    contexts = [m.get("context_id") for m in server.peers[0].json_messages() if "text" in m]
    assert contexts == ["u1", "u1~2"]


async def test_handshake_401_is_not_retryable() -> None:
    async with FakeProviderServer(reject=(401, "invalid api key")) as server:
        with pytest.raises(ProviderError) as info:
            async with synthesizer(server.url).connect(MULAW_8K):
                pass
    assert info.value.status == 401
    assert not info.value.retryable
