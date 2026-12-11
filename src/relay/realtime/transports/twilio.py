"""Twilio Media Streams transport (bidirectional ``<Connect><Stream>``).

Wire format (https://www.twilio.com/docs/voice/media-streams/websocket-messages):

* inbound: ``connected`` then ``start`` (streamSid, callSid, mediaFormat, customParameters),
  then ``media`` (base64 mu-law, ``media.timestamp`` ms since stream start), ``mark`` (echo of
  a mark we sent: played, or flushed by ``clear``), ``dtmf``, and finally ``stop``.
* outbound: ``media`` {streamSid, media.payload} with raw mu-law (no file headers), ``mark``
  {streamSid, mark.name}, ``clear`` {streamSid}. Relay does not send ``dtmf``.

Twilio delivers a stream over one WebSocket in order, so no re-sequencing is needed. A
bidirectional stream only stops when the call ends or the server closes the socket, so a
``stop`` we did not cause means the far end hung up.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable

from relay.domain.jsontypes import JsonObject
from relay.realtime.audio import MULAW_8K, AudioFrame
from relay.realtime.protocols import (
    CallInfo,
    DtmfReceived,
    InboundAudio,
    MarkAcknowledged,
    StreamStarted,
    TransportEvent,
)
from relay.realtime.transports._base import CarrierTransport, EndCall
from relay.realtime.transports._wire import (
    MalformedPayload,
    PeerClosed,
    WebSocketLike,
    decode_payload,
    field_of,
    int_or_none,
    parse_message,
)
from relay.realtime.transports.errors import StreamHandshakeError, UnsupportedMediaFormat

log = logging.getLogger(__name__)

CARRIER = "twilio"
HANDSHAKE_TIMEOUT_S = 10.0
_MULAW_ENCODING = "audio/x-mulaw"


class TwilioMediaTransport(CarrierTransport):
    carrier_name = CARRIER

    def __init__(self, ws: WebSocketLike, call: CallInfo, *, end_call: EndCall) -> None:
        super().__init__(ws, call, end_call=end_call)

    @classmethod
    async def accept(
        cls,
        ws: WebSocketLike,
        *,
        end_call: EndCall,
        handshake_timeout_s: float = HANDSHAKE_TIMEOUT_S,
        authorize: Callable[[CallInfo], None] | None = None,
    ) -> TwilioMediaTransport:
        """Read ``connected`` and ``start`` and return a transport whose ``call`` is known.

        ``start`` is not signed, so ``authorize`` (the route's stream-binding check) decides
        whether its ``callSid`` and ``customParameters`` may be trusted before any transport
        -- and with it the REST hangup for that ``callSid`` -- exists.

        Raises ``StreamHandshakeError`` (protocol violation, timeout, socket closed; its
        subclass ``StreamBindingInvalid`` from ``authorize``) or ``UnsupportedMediaFormat``.
        The caller owns the socket and closes it on failure.
        """
        try:
            async with asyncio.timeout(handshake_timeout_s):
                first = await _next_object(ws)
                if first.get("event") != "connected":
                    raise StreamHandshakeError(
                        CARRIER, f"expected 'connected', got {first.get('event')!r}"
                    )
                start = await _next_object(ws)
        except TimeoutError:
            raise StreamHandshakeError(CARRIER, "no 'start' within the handshake timeout") from None
        except PeerClosed as exc:
            raise StreamHandshakeError(CARRIER, f"socket closed during handshake: {exc}") from exc
        if start.get("event") != "start":
            raise StreamHandshakeError(CARRIER, f"expected 'start', got {start.get('event')!r}")
        call = parse_start(start)
        if authorize is not None:
            authorize(call)
        return cls(ws, call, end_call=end_call)

    # --- outbound wire format --------------------------------------------------------------

    def _media_message(self, payload_b64: str) -> JsonObject:
        return {
            "event": "media",
            "streamSid": self._call.stream_id,
            "media": {"payload": payload_b64},
        }

    def _mark_message(self, name: str) -> JsonObject:
        return {"event": "mark", "streamSid": self._call.stream_id, "mark": {"name": name}}

    def _clear_message(self) -> JsonObject:
        return {"event": "clear", "streamSid": self._call.stream_id}

    # --- inbound ---------------------------------------------------------------------------

    async def _event_stream(self) -> AsyncIterator[TransportEvent]:
        yield StreamStarted(self._call)
        while True:
            try:
                text = await self._ws.receive_text()
            except PeerClosed as exc:
                stopped = self._socket_lost(exc)
                if stopped is not None:
                    yield stopped
                return
            message = parse_message(text)
            if message is None:
                log.warning("twilio stream %s: ignoring non-JSON frame", self._call.stream_id)
                continue
            event = message.get("event")
            if event == "media":
                inbound = self._inbound_audio(message)
                if inbound is not None:
                    yield inbound
            elif event == "mark":
                name = field_of(message, "mark", "name")
                if isinstance(name, str):
                    yield MarkAcknowledged(name)
            elif event == "dtmf":
                digit = field_of(message, "dtmf", "digit")
                if isinstance(digit, str) and digit:
                    yield DtmfReceived(digit)
            elif event == "stop":
                stopped = self._carrier_stop()
                if stopped is not None:
                    yield stopped
                return
            else:
                # 'connected'/'start' repeats and future event types carry nothing we act on.
                log.debug("twilio stream %s: ignoring event %r", self._call.stream_id, event)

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
        return InboundAudio(AudioFrame(data, MULAW_8K), int_or_none(media.get("timestamp")))


def parse_start(message: JsonObject) -> CallInfo:
    """Build ``CallInfo`` from a documented ``start`` message; strict about the format."""
    start = message.get("start")
    if not isinstance(start, dict):
        raise StreamHandshakeError(CARRIER, "'start' message has no start object")
    stream_sid = start.get("streamSid") or message.get("streamSid")
    call_sid = start.get("callSid")
    if not isinstance(stream_sid, str) or not stream_sid:
        raise StreamHandshakeError(CARRIER, "'start' is missing streamSid")
    if not isinstance(call_sid, str) or not call_sid:
        raise StreamHandshakeError(CARRIER, "'start' is missing callSid")
    fmt = start.get("mediaFormat")
    if not isinstance(fmt, dict):
        raise UnsupportedMediaFormat(CARRIER, "'start' is missing mediaFormat")
    encoding, rate, channels = fmt.get("encoding"), fmt.get("sampleRate"), fmt.get("channels", 1)
    if encoding != _MULAW_ENCODING or int_or_none(rate) != 8000 or int_or_none(channels) != 1:
        raise UnsupportedMediaFormat(
            CARRIER,
            f"media format {encoding!r}/{rate!r} Hz/{channels!r} ch is not mu-law 8 kHz mono",
        )
    raw_params = start.get("customParameters") or {}
    if not isinstance(raw_params, dict):
        raise StreamHandshakeError(CARRIER, "customParameters is not an object")
    parameters = {str(k): v if isinstance(v, str) else str(v) for k, v in raw_params.items()}
    return CallInfo(
        carrier=CARRIER,
        call_id=call_sid,
        stream_id=stream_sid,
        from_number=None,
        to_number=None,
        inbound_format=MULAW_8K,
        outbound_format=MULAW_8K,
        parameters=parameters,
    )


async def _next_object(ws: WebSocketLike) -> JsonObject:
    message = parse_message(await ws.receive_text())
    if message is None:
        raise StreamHandshakeError(CARRIER, "handshake frame is not a JSON object")
    return message
