"""Carrier wire fixtures and a scripted WebSocket (tests only).

FIXTURES: every message builder below reproduces a payload format documented by the carrier
(field names, nesting and value types as published), with the carrier's example identifiers
replaced by test identifiers:

* Twilio Media Streams -- https://www.twilio.com/docs/voice/media-streams/websocket-messages
  (``connected``, ``start``, ``media``, ``mark``, ``dtmf``, ``stop``; numbers as strings).
* Telnyx media streaming -- https://developers.telnyx.com/docs/voice/programmable-voice/media-streaming
  (``connected``, ``start`` with ``media_format``, ``media``, ``mark``, ``dtmf``, ``stop``,
  ``error`` with codes 100002-100005) and the Call Control webhook envelope
  (``data.event_type``/``data.id``/``data.payload``) from the Telnyx OpenAPI ``CallInitiated``
  and ``CallSpeakEnded`` schemas.
"""

from __future__ import annotations

import asyncio
import base64
import json
from collections.abc import Mapping
from dataclasses import dataclass, field

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from relay.domain.jsontypes import JsonObject
from relay.realtime.audio import FRAME_MS, MULAW_8K
from relay.realtime.transports._wire import CLOSE_NORMAL, PeerClosed

FRAME_BYTES = MULAW_8K.bytes_for_ms(FRAME_MS)

TWILIO_ACCOUNT_SID = "AC" + "0" * 32
TWILIO_CALL_SID = "CA" + "1" * 32
TWILIO_STREAM_SID = "MZ" + "2" * 32
TELNYX_CALL_CONTROL_ID = "v2:test-call-control-id-0001"
TELNYX_STREAM_ID = "32de0dea-53cb-4b21-89a4-9e1819c043bc"


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def media_payload(message: JsonObject) -> bytes:
    """Decoded ``media.payload`` of an outbound media message."""
    media = message.get("media")
    assert isinstance(media, dict)
    payload = media.get("payload")
    assert isinstance(payload, str)
    return base64.b64decode(payload)


def tagged_frame(tag: int, nbytes: int = FRAME_BYTES) -> bytes:
    """A mu-law payload whose bytes identify it (``tag`` in every byte)."""
    return bytes([tag % 256]) * nbytes


# --- Twilio (documented message formats) ----------------------------------------------------


def twilio_connected() -> JsonObject:
    return {"event": "connected", "protocol": "Call", "version": "1.0.0"}


def twilio_start(
    *,
    custom: Mapping[str, str] | None = None,
    encoding: str = "audio/x-mulaw",
    sample_rate: int = 8000,
) -> JsonObject:
    return {
        "event": "start",
        "sequenceNumber": "1",
        "start": {
            "accountSid": TWILIO_ACCOUNT_SID,
            "streamSid": TWILIO_STREAM_SID,
            "callSid": TWILIO_CALL_SID,
            "tracks": ["inbound"],
            "mediaFormat": {"encoding": encoding, "sampleRate": sample_rate, "channels": 1},
            "customParameters": dict(custom or {}),
        },
        "streamSid": TWILIO_STREAM_SID,
    }


def twilio_media(seq: int, chunk: int, timestamp_ms: int, payload: bytes) -> JsonObject:
    return {
        "event": "media",
        "sequenceNumber": str(seq),
        "media": {
            "track": "inbound",
            "chunk": str(chunk),
            "timestamp": str(timestamp_ms),
            "payload": b64(payload),
        },
        "streamSid": TWILIO_STREAM_SID,
    }


def twilio_mark(seq: int, name: str) -> JsonObject:
    return {
        "event": "mark",
        "sequenceNumber": str(seq),
        "streamSid": TWILIO_STREAM_SID,
        "mark": {"name": name},
    }


def twilio_dtmf(seq: int, digit: str) -> JsonObject:
    return {
        "event": "dtmf",
        "streamSid": TWILIO_STREAM_SID,
        "sequenceNumber": str(seq),
        "dtmf": {"track": "inbound", "digit": digit},
    }


def twilio_stop(seq: int) -> JsonObject:
    return {
        "event": "stop",
        "sequenceNumber": str(seq),
        "stop": {"accountSid": TWILIO_ACCOUNT_SID, "callSid": TWILIO_CALL_SID},
        "streamSid": TWILIO_STREAM_SID,
    }


# --- Telnyx (documented message formats) ----------------------------------------------------


def telnyx_connected() -> JsonObject:
    return {"event": "connected", "version": "1.0.0"}


def telnyx_start(*, seq: int = 1, encoding: str = "PCMU", sample_rate: int = 8000) -> JsonObject:
    return {
        "event": "start",
        "sequence_number": str(seq),
        "start": {
            "user_id": "3e6f995f-85f7-4705-9741-53b116d28237",
            "call_control_id": TELNYX_CALL_CONTROL_ID,
            "call_session_id": "ff55a038-6f5d-11ef-9692-02420aeffb1f",
            "from": "+15550100001",
            "to": "+15550100002",
            "tags": [],
            "client_state": "",
            "media_format": {"encoding": encoding, "sample_rate": sample_rate, "channels": 1},
        },
        "stream_id": TELNYX_STREAM_ID,
    }


def telnyx_media(seq: int, payload: bytes, *, rtp_timestamp: int | None = None) -> JsonObject:
    return {
        "event": "media",
        "sequence_number": str(seq),
        "media": {
            "track": "inbound",
            "chunk": str(seq),
            "timestamp": str(rtp_timestamp if rtp_timestamp is not None else seq * 160),
            "payload": b64(payload),
        },
        "stream_id": TELNYX_STREAM_ID,
    }


def telnyx_mark(seq: int, name: str) -> JsonObject:
    return {
        "event": "mark",
        "stream_id": TELNYX_STREAM_ID,
        "sequence_number": str(seq),
        "mark": {"name": name},
    }


def telnyx_dtmf(seq: int, digit: str) -> JsonObject:
    return {
        "event": "dtmf",
        "stream_id": TELNYX_STREAM_ID,
        "occurred_at": "2026-06-05T08:54:19.698408Z",
        "sequence_number": str(seq),
        "dtmf": {"digit": digit},
    }


def telnyx_stop(seq: int) -> JsonObject:
    return {
        "event": "stop",
        "sequence_number": str(seq),
        "stop": {
            "user_id": "3e6f995f-85f7-4705-9741-53b116d28237",
            "call_control_id": TELNYX_CALL_CONTROL_ID,
        },
        "stream_id": TELNYX_STREAM_ID,
    }


def telnyx_error(code: int, title: str, detail: str = "") -> JsonObject:
    return {
        "event": "error",
        "payload": {"code": code, "title": title, "detail": detail},
        "stream_id": TELNYX_STREAM_ID,
    }


def telnyx_webhook(
    event_type: str,
    payload: JsonObject,
    *,
    event_id: str = "0ccc7b54-4df3-4bca-a65a-3da1ecc777f0",
) -> bytes:
    envelope: JsonObject = {
        "data": {
            "record_type": "event",
            "event_type": event_type,
            "id": event_id,
            "occurred_at": "2026-12-10T12:00:00.000Z",
            "payload": payload,
        },
        "meta": {"attempt": 1, "delivered_to": "https://relay.example.test/voice/telnyx/webhook"},
    }
    return json.dumps(envelope).encode()


def telnyx_call_initiated(
    *, direction: str = "incoming", call_control_id: str = TELNYX_CALL_CONTROL_ID
) -> JsonObject:
    return {
        "call_control_id": call_control_id,
        "connection_id": "7267xxxxxxxxxxxxxx",
        "call_leg_id": "428c31b6-7af4-4bcb-b7f5-5013ef9657c1",
        "call_session_id": "428c31b6-abf3-3bc1-b7f4-5013ef9657c1",
        "from": "+15550100001",
        "to": "+15550100002",
        "direction": direction,
        "state": "parked",
        "start_time": "2026-12-10T12:00:00.000Z",
    }


@dataclass
class TelnyxSigner:
    """An Ed25519 key pair standing in for the Telnyx account key."""

    key: Ed25519PrivateKey = field(default_factory=Ed25519PrivateKey.generate)

    @property
    def public_b64(self) -> str:
        raw = self.key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
        return b64(raw)

    def headers(self, payload: bytes, timestamp: str) -> dict[str, str]:
        signature = self.key.sign(timestamp.encode() + b"|" + payload)
        return {"telnyx-signature-ed25519": b64(signature), "telnyx-timestamp": timestamp}


# --- scripted WebSocket -----------------------------------------------------------------------


@dataclass(frozen=True)
class _Closed:
    code: int | None


class ScriptedSocket:
    """``WebSocketLike`` test double: the test plays the carrier.

    ``yield_on_send`` suspends inside every ``send_text`` so concurrent senders interleave
    as much as the event loop allows -- the condition under which send ordering can break.
    """

    def __init__(self, *, yield_on_send: bool = False) -> None:
        self._inbound: asyncio.Queue[str | _Closed] = asyncio.Queue()
        self.sent: list[JsonObject] = []
        self.closed_with: int | None = None
        self._closed = False
        self._yield_on_send = yield_on_send

    # carrier side
    def feed(self, *messages: JsonObject | str) -> None:
        for message in messages:
            self._inbound.put_nowait(message if isinstance(message, str) else json.dumps(message))

    def peer_close(self, code: int | None = 1006) -> None:
        self._inbound.put_nowait(_Closed(code))

    # WebSocketLike
    async def receive_text(self) -> str:
        if self._closed and self._inbound.empty():
            raise PeerClosed(self.closed_with, "closed locally")
        item = await self._inbound.get()
        if isinstance(item, _Closed):
            self._closed = True
            raise PeerClosed(item.code)
        return item

    async def send_text(self, data: str) -> None:
        if self._closed:
            raise PeerClosed(self.closed_with)
        if self._yield_on_send:
            await asyncio.sleep(0)
        if self._closed:
            raise PeerClosed(self.closed_with)
        self.sent.append(json.loads(data))

    async def close(self, code: int = CLOSE_NORMAL, reason: str = "") -> None:
        if self._closed:
            return
        self._closed = True
        self.closed_with = code
        self._inbound.put_nowait(_Closed(code))
