"""TwilioMediaTransport against documented Media Streams payloads (see fixtures)."""

from __future__ import annotations

import asyncio
import base64

import pytest

from relay.domain.errors import ProviderError, TransportClosed
from relay.domain.jsontypes import JsonObject
from relay.realtime.audio import MULAW_8K, PCM16_8K, AudioFrame
from relay.realtime.protocols import (
    DtmfReceived,
    InboundAudio,
    MarkAcknowledged,
    StopReason,
    StreamStarted,
    StreamStopped,
    TransportEvent,
)
from relay.realtime.transports._wire import field_of
from relay.realtime.transports.errors import StreamHandshakeError, UnsupportedMediaFormat
from relay.realtime.transports.twilio import TwilioMediaTransport
from tests.transports.fixtures import (
    FRAME_BYTES,
    TWILIO_CALL_SID,
    TWILIO_STREAM_SID,
    ScriptedSocket,
    media_payload,
    tagged_frame,
    twilio_connected,
    twilio_dtmf,
    twilio_mark,
    twilio_media,
    twilio_start,
    twilio_stop,
)


class EndCallRecorder:
    def __init__(self, *, fail_first: bool = False, delay_s: float = 0.0) -> None:
        self.calls: list[str] = []
        self._fail_first = fail_first
        self._delay_s = delay_s

    async def __call__(self, call_id: str) -> None:
        self.calls.append(call_id)
        if self._delay_s:
            await asyncio.sleep(self._delay_s)
        if self._fail_first and len(self.calls) == 1:
            raise ProviderError("twilio", "HTTP 503", status=503, retryable=True)


async def _accepted(
    socket: ScriptedSocket, end_call: EndCallRecorder | None = None
) -> TwilioMediaTransport:
    socket.feed(twilio_connected(), twilio_start(custom={"session": "cs-1", "portfolio": "p-1"}))
    return await TwilioMediaTransport.accept(socket, end_call=end_call or EndCallRecorder())


async def _collect(transport: TwilioMediaTransport) -> list[TransportEvent]:
    return [event async for event in transport.events()]


async def test_accept_builds_call_info_from_start() -> None:
    transport = await _accepted(ScriptedSocket())
    call = transport.call
    assert transport.carrier == "twilio"
    assert (call.carrier, call.call_id, call.stream_id) == (
        "twilio",
        TWILIO_CALL_SID,
        TWILIO_STREAM_SID,
    )
    assert call.inbound_format == MULAW_8K
    assert call.outbound_format == MULAW_8K
    assert dict(call.parameters) == {"session": "cs-1", "portfolio": "p-1"}


@pytest.mark.parametrize(("encoding", "rate"), [("audio/l16", 8000), ("audio/x-mulaw", 16000)])
async def test_accept_rejects_other_media_formats(encoding: str, rate: int) -> None:
    socket = ScriptedSocket()
    socket.feed(twilio_connected(), twilio_start(encoding=encoding, sample_rate=rate))
    with pytest.raises(UnsupportedMediaFormat):
        await TwilioMediaTransport.accept(socket, end_call=EndCallRecorder())


async def test_accept_requires_connected_then_start() -> None:
    socket = ScriptedSocket()
    socket.feed(twilio_start())
    with pytest.raises(StreamHandshakeError, match="connected"):
        await TwilioMediaTransport.accept(socket, end_call=EndCallRecorder())


async def test_accept_times_out_without_start() -> None:
    socket = ScriptedSocket()
    socket.feed(twilio_connected())
    with pytest.raises(StreamHandshakeError, match="timeout"):
        await TwilioMediaTransport.accept(
            socket, end_call=EndCallRecorder(), handshake_timeout_s=0.05
        )


async def test_accept_fails_cleanly_when_socket_closes() -> None:
    socket = ScriptedSocket()
    socket.feed(twilio_connected())
    socket.peer_close(1006)
    with pytest.raises(StreamHandshakeError, match="closed"):
        await TwilioMediaTransport.accept(socket, end_call=EndCallRecorder())


async def test_event_order_and_exactly_one_stop() -> None:
    socket = ScriptedSocket()
    transport = await _accepted(socket)
    socket.feed(
        twilio_media(2, 1, 0, tagged_frame(1)),
        twilio_media(3, 2, 20, tagged_frame(2)),
        twilio_dtmf(4, "5"),
        twilio_mark(5, "u1.0"),
        "not json",
        {"event": "media", "media": {"payload": "%%%not-base64%%%"}},
        twilio_stop(6),
        twilio_media(7, 3, 40, tagged_frame(3)),  # after stop: never delivered
    )
    events = await _collect(transport)
    assert isinstance(events[0], StreamStarted)
    assert events[0].call is transport.call
    audio = [e for e in events if isinstance(e, InboundAudio)]
    assert [a.frame.data[0] for a in audio] == [1, 2]
    assert [a.carrier_timestamp_ms for a in audio] == [0, 20]
    assert events[3:5] == [DtmfReceived("5"), MarkAcknowledged("u1.0")]
    stops = [e for e in events if isinstance(e, StreamStopped)]
    assert stops == [events[-1]]
    assert stops[0].reason is StopReason.CALLER_HANGUP


async def test_sends_after_stop_raise_transport_closed() -> None:
    socket = ScriptedSocket()
    transport = await _accepted(socket)
    socket.feed(twilio_stop(2))
    await _collect(transport)
    with pytest.raises(TransportClosed):
        await transport.send_audio(AudioFrame(tagged_frame(1), MULAW_8K))
    with pytest.raises(TransportClosed):
        await transport.send_mark("late")
    with pytest.raises(TransportClosed):
        await transport.clear()


async def test_socket_loss_without_stop_is_transport_lost() -> None:
    socket = ScriptedSocket()
    transport = await _accepted(socket)
    socket.feed(twilio_media(2, 1, 0, tagged_frame(1)))
    socket.peer_close(1006)
    events = await _collect(transport)
    assert isinstance(events[-1], StreamStopped)
    assert events[-1].reason is StopReason.TRANSPORT_LOST
    assert "1006" in events[-1].detail
    with pytest.raises(TransportClosed):
        await transport.send_mark("x")


async def test_events_can_be_consumed_only_once() -> None:
    transport = await _accepted(ScriptedSocket())
    transport.events()
    with pytest.raises(RuntimeError):
        transport.events()


async def test_outbound_wire_format() -> None:
    socket = ScriptedSocket()
    transport = await _accepted(socket)
    await transport.send_audio(AudioFrame(tagged_frame(7), MULAW_8K))
    await transport.send_mark("u1.0")
    await transport.clear()
    assert socket.sent == [
        {
            "event": "media",
            "streamSid": TWILIO_STREAM_SID,
            "media": {"payload": base64.b64encode(tagged_frame(7)).decode()},
        },
        {"event": "mark", "streamSid": TWILIO_STREAM_SID, "mark": {"name": "u1.0"}},
        {"event": "clear", "streamSid": TWILIO_STREAM_SID},
    ]


async def test_outbound_audio_is_normalised_to_20ms_frames() -> None:
    socket = ScriptedSocket()
    transport = await _accepted(socket)
    # 50 ms in one call: two 20 ms frames now, 10 ms held until more audio or a mark.
    await transport.send_audio(AudioFrame(tagged_frame(1, FRAME_BYTES * 5 // 2), MULAW_8K))
    assert len(socket.sent) == 2
    await transport.send_mark("end")
    payloads = [media_payload(m) for m in socket.sent[:-1]]
    assert [len(p) for p in payloads] == [FRAME_BYTES] * 3
    # The 10 ms remainder is padded with mu-law silence so the mark follows all audio sent.
    assert payloads[2] == tagged_frame(1, FRAME_BYTES // 2) + b"\xff" * (FRAME_BYTES // 2)
    assert socket.sent[-1]["event"] == "mark"


async def test_clear_discards_partial_frame() -> None:
    socket = ScriptedSocket()
    transport = await _accepted(socket)
    await transport.send_audio(AudioFrame(tagged_frame(1, FRAME_BYTES // 2), MULAW_8K))
    await transport.clear()
    await transport.send_mark("after-clear")
    assert [m["event"] for m in socket.sent] == ["clear", "mark"]


async def test_rejects_non_mulaw_outbound_audio() -> None:
    transport = await _accepted(ScriptedSocket())
    with pytest.raises(ValueError, match="mulaw"):
        await transport.send_audio(AudioFrame(b"\x00\x00" * 160, PCM16_8K))


async def test_concurrent_senders_keep_call_order() -> None:
    """A multi-frame send_audio must not be split by a mark or clear issued after it, even
    when every socket write suspends."""
    socket = ScriptedSocket(yield_on_send=True)
    transport = await _accepted(socket)
    expected: list[tuple[str, int | str]] = []
    tasks = []
    for utterance in range(6):
        frames = 3 + utterance % 3
        audio = AudioFrame(tagged_frame(utterance, FRAME_BYTES * frames), MULAW_8K)
        tasks.append(asyncio.create_task(transport.send_audio(audio)))
        expected += [("media", utterance)] * frames
        tasks.append(asyncio.create_task(transport.send_mark(f"u{utterance}")))
        expected.append(("mark", f"u{utterance}"))
        if utterance % 2:
            tasks.append(asyncio.create_task(transport.clear()))
            expected.append(("clear", ""))
    await asyncio.gather(*tasks)

    def describe(message: JsonObject) -> tuple[str, int | str]:
        if message["event"] == "media":
            return ("media", media_payload(message)[0])
        if message["event"] == "mark":
            name = field_of(message, "mark", "name")
            assert isinstance(name, str)
            return ("mark", name)
        return ("clear", "")

    assert [describe(m) for m in socket.sent] == expected


async def test_hangup_is_idempotent_and_closes() -> None:
    socket = ScriptedSocket()
    end_call = EndCallRecorder(delay_s=0.01)
    transport = await _accepted(socket, end_call)
    events_task = asyncio.create_task(_collect(transport))
    await asyncio.gather(transport.hangup(), transport.hangup(), transport.hangup())
    await transport.hangup()
    assert end_call.calls == [TWILIO_CALL_SID]
    assert socket.closed_with == 1000
    events = await events_task
    assert isinstance(events[-1], StreamStopped)
    assert events[-1].reason is StopReason.LOCAL_HANGUP
    with pytest.raises(TransportClosed):
        await transport.send_mark("x")


async def test_hangup_after_carrier_stop_makes_no_request() -> None:
    socket = ScriptedSocket()
    end_call = EndCallRecorder()
    transport = await _accepted(socket, end_call)
    socket.feed(twilio_stop(2))
    await _collect(transport)
    await transport.hangup()
    assert end_call.calls == []


async def test_failed_hangup_still_closes_and_can_be_retried() -> None:
    socket = ScriptedSocket()
    end_call = EndCallRecorder(fail_first=True)
    transport = await _accepted(socket, end_call)
    with pytest.raises(ProviderError):
        await transport.hangup()
    assert socket.closed_with == 1000
    await transport.hangup()
    await transport.hangup()
    assert end_call.calls == [TWILIO_CALL_SID, TWILIO_CALL_SID]


async def test_local_close_ends_events_once() -> None:
    socket = ScriptedSocket()
    transport = await _accepted(socket)
    events_task = asyncio.create_task(_collect(transport))
    await asyncio.sleep(0)
    await transport.close()
    await transport.close()
    events = await events_task
    assert [type(e) for e in events] == [StreamStarted, StreamStopped]
    assert events[-1].reason is StopReason.LOCAL_HANGUP  # type: ignore[union-attr]
