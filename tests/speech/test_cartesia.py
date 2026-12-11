"""Cartesia TTS WebSocket contract tests against a fake server.

Server messages are fixtures built from the documented ``/tts/websocket`` AsyncAPI schema
(``chunk``, ``timestamps`` with ``word_timestamps`` in seconds, ``done``, ``error``).
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from relay.domain.errors import ProviderError
from relay.realtime.audio import MULAW_8K
from relay.realtime.protocols import TextCheckpoint
from relay.realtime.speech.cartesia import CartesiaOptions, CartesiaSynthesizer
from tests.speech.fakes import TEST_WS, FakeProviderServer, Peer, adapter_tasks, b64, collect

KEY = "ca-test-key-0004"
VERSION = "2026-08-14"


def synthesizer(url: str, **options: Any) -> CartesiaSynthesizer:
    return CartesiaSynthesizer(
        api_key=KEY,
        voice_id="voice-ca",
        model_id="sonic-3",
        api_version=VERSION,
        base_url=url,
        options=CartesiaOptions(**options),
        ws_options=TEST_WS,
    )


def chunk(context: str, data: bytes, *, done: bool = False) -> dict[str, Any]:
    return {
        "type": "chunk",
        "data": b64(data),
        "done": done,
        "status_code": 206,
        "step_time": 12.0,
        "context_id": context,
    }


def timestamps(
    context: str, words: list[str], starts: list[float], ends: list[float]
) -> dict[str, Any]:
    return {
        "type": "timestamps",
        "done": False,
        "status_code": 206,
        "context_id": context,
        "word_timestamps": {"words": words, "start": starts, "end": ends},
    }


def done(context: str) -> dict[str, Any]:
    return {"type": "done", "done": True, "status_code": 206, "context_id": context}


def ends_context(context: str) -> Any:
    return lambda m: m.get("context_id") == context and m.get("continue") is False


async def test_handshake_requests_timestamps_and_completion() -> None:
    text = "Your appointment is at 3 pm."

    async def script(peer: Peer) -> None:
        await peer.recv_until(ends_context("u1"))
        await peer.send_json(chunk("u1", b"\x01" * 8000))  # 1 s
        await peer.send_json(
            timestamps(
                "u1",
                ["Your", "appointment", "is", "at", "three", "p.m."],
                [0.0, 0.2, 0.6, 0.7, 0.8, 1.1],
                [0.18, 0.55, 0.68, 0.78, 1.05, 1.4],
            )
        )
        await peer.send_json(chunk("u1", b"\x02" * 4000))  # 0.5 s
        await peer.send_json(done("u1"))
        await peer.drain_until_closed()

    async with FakeProviderServer(script) as server:
        async with synthesizer(server.url).connect(MULAW_8K) as connection:
            stream = await connection.start("u1")
            await stream.push_text(text)
            await stream.end_input()
            chunks = await collect(stream.chunks())
        assert adapter_tasks() == []

    peer = server.peers[0]
    assert peer.path == "/tts/websocket"
    assert peer.query == {"cartesia_version": VERSION}
    assert peer.headers["X-API-Key"] == KEY
    common = {
        "model_id": "sonic-3",
        "voice": {"id": "voice-ca"},
        "output_format": {"container": "raw", "encoding": "pcm_mulaw", "sample_rate": 8000},
        "add_timestamps": True,
        "use_normalized_timestamps": False,
        "max_buffer_delay_ms": 0,
        "context_id": "u1",
    }
    assert peer.json_messages() == [
        {**common, "transcript": text, "continue": True},
        {**common, "transcript": "", "continue": False},
    ]
    assert b"".join(c.audio for c in chunks) == b"\x01" * 8000 + b"\x02" * 4000
    cps = [cp for c in chunks for cp in c.checkpoints]
    assert cps == [
        TextCheckpoint(180, len("Your")),
        TextCheckpoint(550, len("Your appointment")),
        TextCheckpoint(680, len("Your appointment is")),
        TextCheckpoint(780, len("Your appointment is at")),
        # "3" is voiced as "three": it completes when the next pushed word ("pm.", voiced
        # "p.m.") matches, at the end of "three".
        TextCheckpoint(1050, len("Your appointment is at 3")),
        TextCheckpoint(1400, len(text)),
    ]
    assert chunks[-1].is_last


async def test_cancel_sends_cancel_and_drops_late_output() -> None:
    read_one = asyncio.Event()

    async def script(peer: Peer) -> None:
        await peer.recv_json()
        await peer.send_json(chunk("u1", b"\x01" * 160))
        await read_one.wait()
        await peer.recv_until(lambda m: m.get("cancel") is True)
        # Generation already in progress continues after cancel (documented).
        await peer.send_json(chunk("u1", b"\x02" * 160))
        await peer.send_json(done("u1"))
        await peer.drain_until_closed()

    async with (
        FakeProviderServer(script) as server,
        synthesizer(server.url).connect(MULAW_8K) as connection,
    ):
        stream = await connection.start("u1")
        await stream.push_text("I will check on that for you. ")
        chunks = stream.chunks()
        first = await anext(chunks)
        read_one.set()
        await stream.cancel()
        assert await collect(chunks) == []
        await asyncio.sleep(0.1)
        assert await collect(chunks) == []
    assert first.audio == b"\x01" * 160
    assert {"context_id": "u1", "cancel": True} in server.peers[0].json_messages()


async def test_context_error_fails_only_that_utterance() -> None:
    async def script(peer: Peer) -> None:
        await peer.recv_until(lambda m: m.get("context_id") == "u2")
        await peer.send_json(
            {
                "type": "error",
                "done": True,
                "title": "Invalid voice",
                "message": "The voice is not valid.",
                "error_code": "voice_not_found",
                "status_code": 400,
                "context_id": "u1",
            }
        )
        await peer.send_json(chunk("u2", b"\x07" * 160))
        await peer.send_json(done("u2"))
        await peer.drain_until_closed()

    async with (
        FakeProviderServer(script) as server,
        synthesizer(server.url).connect(MULAW_8K) as connection,
    ):
        bad = await connection.start("u1")
        good = await connection.start("u2")
        await bad.push_text("One. ")
        await good.push_text("Two. ")
        await good.end_input()
        with pytest.raises(ProviderError) as info:
            await collect(bad.chunks())
        ok = await collect(good.chunks())
    assert info.value.status == 400
    assert not info.value.retryable
    assert info.value.provider_code == "voice_not_found"
    assert b"".join(c.audio for c in ok) == b"\x07" * 160


async def test_idle_context_rolls_over_and_output_stays_in_order() -> None:
    async def script(peer: Peer) -> None:
        await peer.recv_json()
        await peer.send_json(chunk("u1", b"\x01" * 800))  # 100 ms
        await peer.send_json(
            timestamps("u1", ["Let", "me", "check."], [0.0, 0.03, 0.06], [0.02, 0.05, 0.1])
        )
        await peer.recv_until(ends_context("u1"))
        nxt = await peer.recv_json()
        assert nxt["context_id"] == "u1.1"
        assert nxt["continue"] is True
        # Output of the new context arrives before the old one finished.
        await peer.send_json(chunk("u1.1", b"\x03" * 800))
        await peer.send_json(timestamps("u1.1", ["Noon", "works."], [0.0, 0.05], [0.04, 0.1]))
        await peer.send_json(chunk("u1", b"\x02" * 800))
        await peer.send_json(done("u1"))
        await peer.recv_until(ends_context("u1.1"))
        await peer.send_json(done("u1.1"))
        await peer.drain_until_closed()

    first, second = "Let me check. ", "Noon works."
    async with FakeProviderServer(script) as server:
        options = {"rollover_idle_s": 0.1, "settle_s": 1.0}
        async with synthesizer(server.url, **options).connect(MULAW_8K) as connection:
            stream = await connection.start("u1")
            await stream.push_text(first)
            chunks = stream.chunks()
            head = await anext(chunks)
            await asyncio.sleep(0.25)  # model stalls (tool call) past the idle threshold
            await stream.push_text(second)
            await stream.end_input()
            rest = await collect(chunks)
    all_chunks = [head, *rest]
    assert b"".join(c.audio for c in all_chunks) == b"\x01" * 800 + b"\x02" * 800 + b"\x03" * 800
    cps = [cp for c in all_chunks for cp in c.checkpoints]
    # Second context's timestamps are anchored after the first context's 200 ms of audio.
    assert cps == [
        TextCheckpoint(20, 3),
        TextCheckpoint(50, 6),
        TextCheckpoint(100, len("Let me check.")),
        TextCheckpoint(240, len(first) + len("Noon")),
        TextCheckpoint(300, len(first + second)),
    ]


async def test_context_that_never_reports_done_settles() -> None:
    async def script(peer: Peer) -> None:
        await peer.recv_until(ends_context("u1"))
        await peer.send_json(chunk("u1", b"\x01" * 160))
        await peer.drain_until_closed()  # no done: e.g. the context expired

    async with (
        FakeProviderServer(script) as server,
        synthesizer(server.url, settle_s=0.2).connect(MULAW_8K) as connection,
    ):
        stream = await connection.start("u1")
        await stream.push_text("Okay. ")
        await stream.end_input()
        chunks = await collect(stream.chunks(), timeout_s=2)
    assert chunks[-1].is_last
    assert chunks[-1].checkpoints == (TextCheckpoint(20, 6),)


async def test_connection_level_error_fails_active_utterances() -> None:
    async def script(peer: Peer) -> None:
        await peer.recv_json()
        await peer.send_json(
            {"type": "error", "title": "Unauthorized", "message": "bad key", "status_code": 401}
        )
        await peer.drain_until_closed()

    async with (
        FakeProviderServer(script) as server,
        synthesizer(server.url).connect(MULAW_8K) as connection,
    ):
        stream = await connection.start("u1")
        await stream.push_text("Hello. ")
        with pytest.raises(ProviderError) as info:
            await collect(stream.chunks())
    assert info.value.status == 401


async def test_handshake_429_is_retryable() -> None:
    async with FakeProviderServer(
        reject=(429, "slow down"), reject_headers={"Retry-After": "3"}
    ) as server:
        with pytest.raises(ProviderError) as info:
            async with synthesizer(server.url).connect(MULAW_8K):
                pass
    assert info.value.retryable
    assert info.value.status == 429
    assert getattr(info.value, "retry_after_s", None) == 3.0
