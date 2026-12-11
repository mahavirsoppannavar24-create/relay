"""Telnyx Call Control media-streaming transport (bidirectional RTP mode, PCMU).

Wire format (https://developers.telnyx.com/docs/voice/programmable-voice/media-streaming):

* inbound: ``connected`` (no sequence number), ``start`` (call_control_id, from, to,
  media_format, ``stream_id`` at the top level), ``media`` (base64 RTP payload without
  headers; ``timestamp`` in RTP clock units), ``mark`` echoes, ``dtmf``, ``stop``, and
  ``error`` frames (no sequence number) with codes 100002-100005.
* outbound: ``media`` {media.payload} in 20 ms PCMU frames, ``mark`` {mark.name}, ``clear``.

Telnyx does not guarantee frame order, so inbound frames go through a ``ReorderBuffer``
keyed by ``sequence_number``. Media that arrives after the window released later frames is
dropped and counted; marks, DTMF and stop are never dropped (a late mark is still a fact the
engine needs). The stream is answered with ``enable_reconnect=false``, so a socket that closes
without ``stop`` ends the call's media for good (``TRANSPORT_LOST``).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass

from relay.domain.jsontypes import JsonObject
from relay.observability import names
from relay.observability.instruments import counter
from relay.realtime.audio import MULAW_8K, AudioFrame
from relay.realtime.protocols import (
    CallInfo,
    DtmfReceived,
    InboundAudio,
    MarkAcknowledged,
    StopReason,
    StreamStarted,
    TransportEvent,
)
from relay.realtime.transports._base import CarrierTransport, EndCall
from relay.realtime.transports._wire import (
    CLOSE_INTERNAL_ERROR,
    MalformedPayload,
    PeerClosed,
    WebSocketLike,
    decode_payload,
    field_of,
    int_or_none,
    parse_message,
)
from relay.realtime.transports.errors import (
    CarrierStreamError,
    StreamHandshakeError,
    UnsupportedMediaFormat,
)
from relay.realtime.transports.reorder import ReorderBuffer

log = logging.getLogger(__name__)

CARRIER = "telnyx"
HANDSHAKE_TIMEOUT_S = 10.0
REORDER_WINDOW = 5
REORDER_DELAY_S = 0.060
MAX_PRESTART_FRAMES = 50
_RTP_CLOCK_PER_MS = 8  # PCMU: 8000 Hz RTP clock
_RTP_WRAP = 1 << 32

STREAM_ERROR_TITLES: Mapping[int, str] = {
    100002: "unknown_error",
    100003: "malformed_frame",
    100004: "invalid_media",
    100005: "rate_limit_reached",
}
NON_FATAL_STREAM_ERRORS = frozenset({100005})
"""``rate_limit_reached`` means Telnyx shed some of our frames; the stream itself is intact
and the pacer's 20 ms cadence recovers. Every other code (including unknown ones) leaves the
stream in an unknown state; with reconnects disabled there is nothing to resume, so the
transport ends the stream as ``TRANSPORT_LOST``."""


@dataclass(frozen=True, slots=True)
class _Stop:
    pass


type _Inbound = TransportEvent | _Stop


class TelnyxMediaTransport(CarrierTransport):
    carrier_name = CARRIER

    def __init__(
        self,
        ws: WebSocketLike,
        call: CallInfo,
        *,
        end_call: EndCall,
        start_sequence: int,
        early_frames: list[JsonObject] | None = None,
        reorder_window: int = REORDER_WINDOW,
        reorder_delay_s: float = REORDER_DELAY_S,
    ) -> None:
        super().__init__(ws, call, end_call=end_call)
        self._buffer: ReorderBuffer[_Inbound] = ReorderBuffer(
            window=reorder_window, max_delay_s=reorder_delay_s, after=start_sequence
        )
        self._early = list(early_frames or [])
        self._rtp_origin: int | None = None
        self.stream_errors: list[CarrierStreamError] = []
        """Every error frame received, fatal or not, for diagnostics."""

    @classmethod
    async def accept(
        cls,
        ws: WebSocketLike,
        *,
        parameters: Mapping[str, str],
        end_call: EndCall,
        handshake_timeout_s: float = HANDSHAKE_TIMEOUT_S,
        reorder_window: int = REORDER_WINDOW,
        reorder_delay_s: float = REORDER_DELAY_S,
    ) -> TelnyxMediaTransport:
        """Read frames until ``start`` and return a transport whose ``call`` is known.

        ``parameters`` are the stream URL's query parameters, already covered by the verified
        handshake signature. Because Telnyx does not guarantee order, frames that overtake
        ``start`` are kept (bounded) and replayed through the reorder buffer.
        """
        early: list[JsonObject] = []
        try:
            async with asyncio.timeout(handshake_timeout_s):
                while True:
                    message = parse_message(await ws.receive_text())
                    if message is None:
                        raise StreamHandshakeError(CARRIER, "handshake frame is not a JSON object")
                    event = message.get("event")
                    if event == "start":
                        break
                    if event == "error":
                        raise _stream_error(message)
                    if event == "stop":
                        raise StreamHandshakeError(CARRIER, "stream stopped before 'start'")
                    if event != "connected":
                        early.append(message)
                        if len(early) > MAX_PRESTART_FRAMES:
                            raise StreamHandshakeError(CARRIER, "too many frames before 'start'")
        except TimeoutError:
            raise StreamHandshakeError(CARRIER, "no 'start' within the handshake timeout") from None
        except PeerClosed as exc:
            raise StreamHandshakeError(CARRIER, f"socket closed during handshake: {exc}") from exc
        call = parse_start(message, parameters)
        return cls(
            ws,
            call,
            end_call=end_call,
            start_sequence=_sequence(message) or 0,
            early_frames=early,
            reorder_window=reorder_window,
            reorder_delay_s=reorder_delay_s,
        )

    # --- outbound wire format --------------------------------------------------------------

    def _media_message(self, payload_b64: str) -> JsonObject:
        return {"event": "media", "media": {"payload": payload_b64}}

    def _mark_message(self, name: str) -> JsonObject:
        return {"event": "mark", "mark": {"name": name}}

    def _clear_message(self) -> JsonObject:
        return {"event": "clear"}

    # --- inbound ---------------------------------------------------------------------------

    async def _event_stream(self) -> AsyncIterator[TransportEvent]:
        loop = asyncio.get_running_loop()
        yield StreamStarted(self._call)
        pending: list[_Inbound] = []
        for frame in self._early:
            pending.extend(self._ingest(frame, loop.time()))
        self._early.clear()
        # One receive is kept outstanding across timer wake-ups instead of being cancelled
        # and re-issued, so no frame can be lost to a cancelled receive.
        receive: asyncio.Task[str] | None = None
        try:
            while True:
                for item in pending:
                    if isinstance(item, _Stop):
                        for event in self._finish(self._carrier_stop()):
                            yield event
                        return
                    yield item
                pending = []
                if receive is None:
                    receive = asyncio.ensure_future(self._ws.receive_text())
                deadline = self._buffer.next_deadline()
                timeout = None if deadline is None else max(0.0, deadline - loop.time())
                done, _ = await asyncio.wait({receive}, timeout=timeout)
                if not done:
                    pending = self._buffer.expire(loop.time())
                    continue
                task, receive = receive, None
                try:
                    text = task.result()
                except PeerClosed as exc:
                    for event in self._finish(self._socket_lost(exc)):
                        yield event
                    return
                message = parse_message(text)
                if message is None:
                    log.warning("telnyx stream %s: ignoring non-JSON frame", self._call.stream_id)
                    continue
                if message.get("event") == "error":
                    stopped = self._on_error(message)
                    if stopped is not None:
                        # Close first: the carrier must not keep streaming into a session that
                        # is already ending, however slowly the consumer drains what follows.
                        await self._abort(CLOSE_INTERNAL_ERROR, "stream error")
                        for event in self._finish(stopped):
                            yield event
                        return
                    continue
                pending = self._ingest(message, loop.time())
        finally:
            if receive is not None:
                # Cancel a pending receive; await it either way so a receive that completed
                # while the consumer was away never leaves an unretrieved exception behind.
                receive.cancel()
                with contextlib.suppress(asyncio.CancelledError, PeerClosed):
                    await receive

    def _finish(self, stopped: TransportEvent | None) -> list[TransportEvent]:
        """Everything still held, in order, then the stop event (if not already emitted)."""
        out = [item for item in self._buffer.drain() if not isinstance(item, _Stop)]
        if stopped is not None:
            out.append(stopped)
        return out

    def _ingest(self, message: JsonObject, now: float) -> list[_Inbound]:
        item = self._classify(message)
        if item is None:
            return []
        seq = _sequence(message)
        if seq is None:
            # Only connected/error frames are documented without a sequence number; anything
            # else without one cannot be ordered and is delivered as it arrives.
            return [item]
        if self._buffer.is_late(seq):
            if isinstance(item, InboundAudio):
                self._count_dropped("late")
                return []
            return [item]
        return self._buffer.offer(seq, item, now)

    def _classify(self, message: JsonObject) -> _Inbound | None:
        event = message.get("event")
        if event == "media":
            return self._inbound_audio(message)
        if event == "mark":
            name = field_of(message, "mark", "name")
            return MarkAcknowledged(name) if isinstance(name, str) else None
        if event == "dtmf":
            digit = field_of(message, "dtmf", "digit")
            return DtmfReceived(digit) if isinstance(digit, str) and digit else None
        if event == "stop":
            return _Stop()
        log.debug("telnyx stream %s: ignoring event %r", self._call.stream_id, event)
        return None

    def _inbound_audio(self, message: JsonObject) -> InboundAudio | None:
        media = message.get("media")
        if not isinstance(media, dict):
            self._count_dropped("malformed")
            return None
        if media.get("track", "inbound") != "inbound":
            return None
        try:
            data = decode_payload(media.get("payload"))
        except MalformedPayload:
            self._count_dropped("malformed")
            return None
        return InboundAudio(AudioFrame(data, MULAW_8K), self._timestamp_ms(media.get("timestamp")))

    def _timestamp_ms(self, raw: object) -> int | None:
        """``media.timestamp`` is the RTP timestamp (8 kHz clock for PCMU, random origin,
        32-bit wrap); expose it as milliseconds since the first inbound media frame."""
        ts = int_or_none(raw)
        if ts is None:
            return None
        if self._rtp_origin is None:
            self._rtp_origin = ts
        return ((ts - self._rtp_origin) % _RTP_WRAP) // _RTP_CLOCK_PER_MS

    def _on_error(self, message: JsonObject) -> TransportEvent | None:
        error = _stream_error(message)
        self.stream_errors.append(error)
        counter(names.M_PROVIDER_ERRORS).add(
            1, {names.ATTR_PROVIDER: CARRIER, names.ATTR_REASON: error.provider_code or "unknown"}
        )
        if int_or_none(error.provider_code) in NON_FATAL_STREAM_ERRORS:
            log.warning("telnyx stream %s: %s", self._call.stream_id, error.message)
            return None
        log.error("telnyx stream %s: %s", self._call.stream_id, error.message)
        return self._stopped(StopReason.TRANSPORT_LOST, error.message)

    @property
    def failure(self) -> CarrierStreamError | None:
        """The last stream error frame received, if any."""
        return self.stream_errors[-1] if self.stream_errors else None


def parse_start(message: JsonObject, parameters: Mapping[str, str]) -> CallInfo:
    start = message.get("start")
    if not isinstance(start, dict):
        raise StreamHandshakeError(CARRIER, "'start' message has no start object")
    call_control_id = start.get("call_control_id")
    stream_id = message.get("stream_id") or start.get("stream_id")
    if not isinstance(call_control_id, str) or not call_control_id:
        raise StreamHandshakeError(CARRIER, "'start' is missing call_control_id")
    if not isinstance(stream_id, str) or not stream_id:
        raise StreamHandshakeError(CARRIER, "'start' is missing stream_id")
    fmt = start.get("media_format")
    if not isinstance(fmt, dict):
        raise UnsupportedMediaFormat(CARRIER, "'start' is missing media_format")
    encoding, rate, channels = fmt.get("encoding"), fmt.get("sample_rate"), fmt.get("channels", 1)
    if (
        not isinstance(encoding, str)
        or encoding.upper() != "PCMU"
        or int_or_none(rate) != 8000
        or int_or_none(channels) != 1
    ):
        raise UnsupportedMediaFormat(
            CARRIER, f"media format {encoding!r}/{rate!r} Hz/{channels!r} ch is not PCMU 8 kHz mono"
        )
    from_number, to_number = start.get("from"), start.get("to")
    return CallInfo(
        carrier=CARRIER,
        call_id=call_control_id,
        stream_id=stream_id,
        from_number=from_number if isinstance(from_number, str) else None,
        to_number=to_number if isinstance(to_number, str) else None,
        inbound_format=MULAW_8K,
        outbound_format=MULAW_8K,
        parameters=dict(parameters),
    )


def _stream_error(message: JsonObject) -> CarrierStreamError:
    payload = message.get("payload")
    payload = payload if isinstance(payload, dict) else {}
    code = int_or_none(payload.get("code"))
    title = payload.get("title")
    detail = payload.get("detail")
    name = title if isinstance(title, str) else STREAM_ERROR_TITLES.get(code or 0, "unknown")
    text = f"stream error {code} {name}" + (f": {detail}" if isinstance(detail, str) else "")
    return CarrierStreamError(CARRIER, text, provider_code=str(code) if code is not None else None)


def _sequence(message: JsonObject) -> int | None:
    return int_or_none(message.get("sequence_number"))
