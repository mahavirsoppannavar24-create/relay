"""Shared WebSocket session behaviour: credentials never logged, bounded channels."""

from __future__ import annotations

import asyncio
import logging

import pytest

from relay.domain.errors import ProviderError
from relay.realtime.audio import MULAW_8K, AudioFrame
from relay.realtime.speech._ws import Channel, ChannelClosed
from relay.realtime.speech.deepgram import DeepgramRecognizer
from relay.realtime.speech.elevenlabs import ElevenLabsSynthesizer
from tests.speech.fakes import TEST_WS, FakeProviderServer, Peer

SECRET = "sk-live-must-never-appear-0005"


async def test_credentials_are_absent_from_debug_logs(caplog: pytest.LogCaptureFixture) -> None:
    async def script(peer: Peer) -> None:
        await peer.recv_until(lambda m: m.get("type") == "CloseStream")
        await peer.close(1000)

    caplog.set_level(logging.DEBUG)
    async with FakeProviderServer(script) as server:
        r = DeepgramRecognizer(api_key=SECRET, base_url=server.url, ws_options=TEST_WS)
        async with r.open(MULAW_8K) as stream:
            await stream.send_audio(AudioFrame(b"\xff" * 320, MULAW_8K))
    assert server.peers[0].headers["Authorization"] == f"Token {SECRET}"
    # Only the client's records: the fake server logs what it received, by design.
    client = [r.getMessage() for r in caplog.records if r.name.startswith("relay.")]
    assert "> Authorization: Token [redacted]" in client
    assert all(SECRET not in message for message in client)


async def test_rejected_handshake_body_is_redacted() -> None:
    async with FakeProviderServer(reject=(403, f"key {SECRET} is disabled")) as server:
        s = ElevenLabsSynthesizer(
            api_key=SECRET, voice_id="v", base_url=server.url, ws_options=TEST_WS
        )
        with pytest.raises(ProviderError) as info:
            async with s.connect(MULAW_8K):
                pass
    assert info.value.status == 403
    assert not info.value.retryable
    assert SECRET not in str(info.value)
    assert "[redacted]" in str(info.value)


async def test_handshake_5xx_is_retryable() -> None:
    async with FakeProviderServer(reject=(503, "maintenance")) as server:
        r = DeepgramRecognizer(api_key="k", base_url=server.url, ws_options=TEST_WS)
        with pytest.raises(ProviderError) as info:
            async with r.open(MULAW_8K):
                pass
    assert info.value.retryable
    assert info.value.status == 503


async def test_unreachable_host_is_a_retryable_network_error() -> None:
    server = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    server.close()
    await server.wait_closed()
    r = DeepgramRecognizer(api_key="k", base_url=f"ws://127.0.0.1:{port}", ws_options=TEST_WS)
    with pytest.raises(ProviderError) as info:
        async with r.open(MULAW_8K):
            pass
    assert info.value.retryable
    assert "network error" in info.value.message


async def test_channel_backpressure_close_and_discard() -> None:
    channel: Channel[int] = Channel(2)
    assert await channel.put(1)
    assert await channel.put(2)
    blocked = asyncio.ensure_future(channel.put(3))
    await asyncio.sleep(0)
    assert not blocked.done()
    assert await channel.get() == 1
    assert await blocked
    channel.close(final=99)
    assert [x async for x in channel] == [2, 3, 99]
    assert not await channel.put(4)


async def test_channel_discard_unblocks_a_waiting_producer() -> None:
    channel: Channel[int] = Channel(1)
    await channel.put(1)
    blocked = asyncio.ensure_future(channel.put(2))
    await asyncio.sleep(0)
    channel.close(discard=True)
    assert await blocked is False
    with pytest.raises(ChannelClosed):
        await channel.get()


async def test_channel_error_is_raised_after_buffered_items() -> None:
    channel: Channel[int] = Channel(4)
    await channel.put(1)
    channel.close(error=ProviderError("p", "boom"))
    assert await channel.get() == 1
    with pytest.raises(ProviderError):
        await channel.get()
    with pytest.raises(ChannelClosed):
        await channel.get()
