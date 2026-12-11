"""TelnyxMediaTransport against documented media-streaming payloads (see fixtures)."""

from __future__ import annotations

import asyncio
import random
from typing import Any

import pytest

from relay.domain.errors import TransportClosed
from relay.observability import names
from relay.realtime.audio import MULAW_8K, AudioFrame
from relay.realtime.protocols import (
    DtmfReceived,
    InboundAudio,
    MarkAcknowledged,
    StopReason,
    StreamStarted,
    StreamStopped,
    TransportEvent,
)
from relay.realtime.transports import _base, telnyx
from relay.realtime.transports.errors import (
    CarrierStreamError,
    StreamHandshakeError,
    UnsupportedMediaFormat,
)
from relay.realtime.transports.telnyx import TelnyxMediaTransport
from tests.testkit.virtual_time import run_virtual
from tests.transports.fixtures import (
    FRAME_BYTES,
    TELNYX_CALL_CONTROL_ID,
    TELNYX_STREAM_ID,
    ScriptedSocket,
    media_payload,
    tagged_frame,
    telnyx_connected,
    telnyx_dtmf,
    telnyx_error,
    telnyx_mark,
    telnyx_media,
    telnyx_start,
    telnyx_stop,
)


class Counts:
    def __init__(self) -> None:
        self.adds: list[tuple[str, dict[str, Any]]] = []

    def __call__(self, name: str) -> Counts.Instrument:
        return Counts.Instrument(self, name)

    class Instrument:
        def __init__(self, owner: Counts, name: str) -> None:
            self._owner, self._name = owner, name

        def add(self, amount: int, attributes: dict[str, Any] | None = None) -> None:
            self._owner.adds.append((self._name, dict(attributes or {})))

    def total(self, name: str, **attrs: str) -> int:
        return sum(
            1 for n, a in self.adds if n == name and all(a.get(k) == v for k, v in attrs.items())
        )


@pytest.fixture
def counts(monkeypatch: pytest.MonkeyPatch) -> Counts:
    recorder = Counts()
    monkeypatch.setattr(_base, "counter", recorder)
    monkeypatch.setattr(telnyx, "counter", recorder)
    return recorder


class EndCall:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def __call__(self, call_id: str) -> None:
        self.calls.append(call_id)
        await asyncio.sleep(0.005)


async def _accepted(
    socket: ScriptedSocket,
    *,
    end_call: EndCall | None = None,
    window: int = 5,
    delay_s: float = 0.06,
) -> TelnyxMediaTransport:
    socket.feed(telnyx_connected(), telnyx_start(seq=1))
    return await TelnyxMediaTransport.accept(
        socket,
        parameters={"session": "cs-9"},
        end_call=end_call or EndCall(),
        reorder_window=window,
        reorder_delay_s=delay_s,
    )


async def _collect(transport: TelnyxMediaTransport) -> list[TransportEvent]:
    return [event async for event in transport.events()]


def _audio_tags(events: list[TransportEvent]) -> list[int]:
    return [e.frame.data[0] for e in events if isinstance(e, InboundAudio)]


async def test_accept_builds_call_info() -> None:
    transport = await _accepted(ScriptedSocket())
    call = transport.call
    assert (call.carrier, call.call_id, call.stream_id) == (
        "telnyx",
        TELNYX_CALL_CONTROL_ID,
        TELNYX_STREAM_ID,
    )
    assert (call.from_number, call.to_number) == ("+15550100001", "+15550100002")
    assert dict(call.parameters) == {"session": "cs-9"}
    assert call.inbound_format == MULAW_8K


async def test_accept_rejects_non_pcmu() -> None:
    socket = ScriptedSocket()
    socket.feed(telnyx_connected(), telnyx_start(encoding="PCMA"))
    with pytest.raises(UnsupportedMediaFormat):
        await TelnyxMediaTransport.accept(socket, parameters={}, end_call=EndCall())


async def test_accept_reports_error_frame_before_start() -> None:
    socket = ScriptedSocket()
    socket.feed(telnyx_connected(), telnyx_error(100002, "unknown_error"))
    with pytest.raises(CarrierStreamError) as info:
        await TelnyxMediaTransport.accept(socket, parameters={}, end_call=EndCall())
    assert info.value.provider_code == "100002"


async def test_accept_times_out() -> None:
    socket = ScriptedSocket()
    socket.feed(telnyx_connected())
    with pytest.raises(StreamHandshakeError):
        await TelnyxMediaTransport.accept(
            socket, parameters={}, end_call=EndCall(), handshake_timeout_s=0.05
        )


@pytest.mark.parametrize("seed", range(8))
async def test_shuffled_frames_are_delivered_in_sequence_order(seed: int) -> None:
    """Fixture: documented media/mark/dtmf frames, sequence numbers 2..41, shuffled within
    blocks of four (displacement below the five-frame window)."""
    rng = random.Random(seed)
    socket = ScriptedSocket()
    transport = await _accepted(socket, delay_s=5.0)  # only the window may release
    frames = []
    for seq in range(2, 42):
        if seq % 10 == 0:
            frames.append((seq, telnyx_mark(seq, f"m{seq}")))
        elif seq % 13 == 0:
            frames.append((seq, telnyx_dtmf(seq, str(seq % 10))))
        else:
            frames.append((seq, telnyx_media(seq, tagged_frame(seq))))
    shuffled = []
    for i in range(0, len(frames), 4):
        block = frames[i : i + 4]
        rng.shuffle(block)
        shuffled += block
    socket.feed(*(message for _, message in shuffled), telnyx_stop(42))
    events = await _collect(transport)

    expected: list[TransportEvent | int] = []
    for seq, message in frames:
        if message["event"] == "mark":
            expected.append(MarkAcknowledged(f"m{seq}"))
        elif message["event"] == "dtmf":
            expected.append(DtmfReceived(str(seq % 10)))
        else:
            expected.append(seq)
    observed: list[TransportEvent | int] = [
        e.frame.data[0] if isinstance(e, InboundAudio) else e for e in events[1:-1]
    ]
    assert isinstance(events[0], StreamStarted)
    assert observed == expected
    assert events[-1] == StreamStopped(StopReason.CALLER_HANGUP, "carrier sent stop")


async def test_media_before_start_is_replayed_in_order() -> None:
    socket = ScriptedSocket()
    socket.feed(
        telnyx_connected(),
        telnyx_media(3, tagged_frame(3)),
        telnyx_media(2, tagged_frame(2)),
        telnyx_start(seq=1),
        telnyx_media(4, tagged_frame(4)),
        telnyx_stop(5),
    )
    transport = await TelnyxMediaTransport.accept(socket, parameters={}, end_call=EndCall())
    events = await _collect(transport)
    assert isinstance(events[0], StreamStarted)
    assert _audio_tags(events) == [2, 3, 4]


def test_gap_released_after_delay_and_late_media_dropped(counts: Counts) -> None:
    # Virtual time: the hold and the release are asserted at exact instants either side of
    # the 0.2 s reorder deadline, independent of how loaded the machine running the suite is.
    async def main() -> list[TransportEvent]:
        socket = ScriptedSocket()
        transport = await _accepted(socket, delay_s=0.2)
        events: list[TransportEvent] = []

        async def consume() -> None:
            async for event in transport.events():
                events.append(event)

        consumer = asyncio.create_task(consume())
        socket.feed(telnyx_media(2, tagged_frame(2)), telnyx_media(4, tagged_frame(4)))
        await asyncio.sleep(0.19)
        assert _audio_tags(events) == [2]  # 4 is held waiting for 3
        await asyncio.sleep(0.02)
        assert _audio_tags(events) == [2, 4]  # released by the deadline, without a new frame
        socket.feed(
            telnyx_media(3, tagged_frame(3)),  # late media: dropped and counted
            telnyx_mark(3, "late-mark"),  # late control frame: still delivered
            telnyx_media(5, tagged_frame(5)),
            telnyx_stop(6),
        )
        await consumer
        return events

    events = run_virtual(main)
    assert _audio_tags(events) == [2, 4, 5]
    assert MarkAcknowledged("late-mark") in events
    assert counts.total(names.M_INBOUND_FRAMES_DROPPED, **{names.ATTR_REASON: "late"}) == 1


async def test_rtp_timestamps_become_relative_milliseconds() -> None:
    socket = ScriptedSocket()
    transport = await _accepted(socket)
    origin = (1 << 32) - 160  # wraps between the first and second frame
    socket.feed(
        telnyx_media(2, tagged_frame(2), rtp_timestamp=origin),
        telnyx_media(3, tagged_frame(3), rtp_timestamp=(origin + 160) % (1 << 32)),
        telnyx_media(4, tagged_frame(4), rtp_timestamp=(origin + 800) % (1 << 32)),
        telnyx_stop(5),
    )
    events = await _collect(transport)
    stamps = [e.carrier_timestamp_ms for e in events if isinstance(e, InboundAudio)]
    assert stamps == [0, 20, 100]


async def test_non_fatal_error_frame_keeps_stream(counts: Counts) -> None:
    socket = ScriptedSocket()
    transport = await _accepted(socket)
    socket.feed(
        telnyx_media(2, tagged_frame(2)),
        telnyx_error(100005, "rate_limit_reached", "Too many requests"),
        telnyx_media(3, tagged_frame(3)),
        telnyx_stop(4),
    )
    events = await _collect(transport)
    assert _audio_tags(events) == [2, 3]
    assert events[-1].reason is StopReason.CALLER_HANGUP  # type: ignore[union-attr]
    assert transport.failure is not None
    assert transport.failure.provider_code == "100005"
    assert counts.total(names.M_PROVIDER_ERRORS, **{names.ATTR_REASON: "100005"}) == 1


@pytest.mark.parametrize(
    ("code", "title"),
    [
        (100002, "unknown_error"),
        (100003, "malformed_frame"),
        (100004, "invalid_media"),
        (100099, "x"),
    ],
)
async def test_fatal_error_frame_ends_stream_as_transport_lost(
    code: int, title: str, counts: Counts
) -> None:
    socket = ScriptedSocket()
    transport = await _accepted(socket, delay_s=5.0)
    socket.feed(
        telnyx_media(2, tagged_frame(2)),
        telnyx_media(4, tagged_frame(4)),  # held behind the gap at 3
        telnyx_error(code, title, "detail text"),
        telnyx_media(5, tagged_frame(5)),
    )
    events = await _collect(transport)
    assert _audio_tags(events) == [2, 4]  # held frames are flushed before the stop
    stop = events[-1]
    assert isinstance(stop, StreamStopped)
    assert stop.reason is StopReason.TRANSPORT_LOST
    assert str(code) in stop.detail
    assert sum(isinstance(e, StreamStopped) for e in events) == 1
    assert socket.closed_with == 1011
    assert transport.failure is not None
    assert transport.failure.provider_code == str(code)
    with pytest.raises(TransportClosed):
        await transport.send_audio(AudioFrame(tagged_frame(1), MULAW_8K))


async def test_socket_loss_is_transport_lost_after_flushing_held_frames() -> None:
    socket = ScriptedSocket()
    transport = await _accepted(socket, delay_s=5.0)
    socket.feed(telnyx_media(3, tagged_frame(3)))
    socket.peer_close(1006)
    events = await _collect(transport)
    assert _audio_tags(events) == [3]
    assert events[-1] == StreamStopped(
        StopReason.TRANSPORT_LOST, "websocket closed without stop (code=1006)"
    )


async def test_outbound_wire_format_and_framing() -> None:
    socket = ScriptedSocket()
    transport = await _accepted(socket)
    await transport.send_audio(AudioFrame(tagged_frame(9, FRAME_BYTES * 3 // 2), MULAW_8K))
    await transport.send_mark("u1.0")
    await transport.clear()
    assert [m["event"] for m in socket.sent] == ["media", "media", "mark", "clear"]
    payloads = [media_payload(m) for m in socket.sent[:2]]
    assert all(len(p) == FRAME_BYTES for p in payloads)
    assert socket.sent[2] == {"event": "mark", "mark": {"name": "u1.0"}}
    assert socket.sent[3] == {"event": "clear"}
    assert "stream_id" not in socket.sent[0]
    assert "streamSid" not in socket.sent[0]


async def test_hangup_idempotent_under_concurrency() -> None:
    socket = ScriptedSocket()
    end_call = EndCall()
    transport = await _accepted(socket, end_call=end_call)
    consumer = asyncio.create_task(_collect(transport))
    await asyncio.gather(*(transport.hangup() for _ in range(5)))
    await transport.hangup()
    assert end_call.calls == [TELNYX_CALL_CONTROL_ID]
    events = await consumer
    assert events[-1].reason is StopReason.LOCAL_HANGUP  # type: ignore[union-attr]


async def test_stop_while_hangup_in_flight_is_local_hangup() -> None:
    socket = ScriptedSocket()

    class SlowEndCall(EndCall):
        async def __call__(self, call_id: str) -> None:
            self.calls.append(call_id)
            socket.feed(telnyx_stop(2))  # the carrier stops the stream while REST is pending
            await asyncio.sleep(0.02)

    end_call = SlowEndCall()
    transport = await _accepted(socket, end_call=end_call)
    consumer = asyncio.create_task(_collect(transport))
    await transport.hangup()
    events = await consumer
    assert events[-1] == StreamStopped(StopReason.LOCAL_HANGUP, "stop after local hangup")
    assert end_call.calls == [TELNYX_CALL_CONTROL_ID]
