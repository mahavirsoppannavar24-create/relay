"""WebSocket abstraction and frame helpers shared by the carrier transports.

The transports are written against ``WebSocketLike`` rather than Starlette's ``WebSocket`` so
the same code runs behind the ASGI routes and under test doubles. The contract is narrow and
explicit about the one thing every implementation must agree on: how a closed peer is
reported (``PeerClosed``), on receive *and* on send.
"""

from __future__ import annotations

import base64
import binascii
import json
from typing import Protocol

from starlette.websockets import WebSocket, WebSocketDisconnect, WebSocketState

from relay.domain.jsontypes import JsonObject
from relay.realtime.audio import FRAME_MS, MULAW_8K, AudioFormat, AudioFrame, FrameAssembler

# RFC 6455 close codes used by the carrier routes.
CLOSE_NORMAL = 1000
CLOSE_PROTOCOL_ERROR = 1002
CLOSE_UNSUPPORTED_DATA = 1003
CLOSE_POLICY_VIOLATION = 1008
CLOSE_INTERNAL_ERROR = 1011


class PeerClosed(Exception):
    """The WebSocket is closed (by the peer, by us, or because the connection was lost)."""

    def __init__(self, code: int | None = None, reason: str = "") -> None:
        super().__init__(f"websocket closed (code={code}) {reason}".strip())
        self.code = code
        self.reason = reason


class WebSocketLike(Protocol):
    async def receive_text(self) -> str:
        """Next text message. Raises ``PeerClosed`` once the connection is closed."""
        ...

    async def send_text(self, data: str) -> None:
        """Send one text message. Raises ``PeerClosed`` if the connection is closed."""
        ...

    async def close(self, code: int = CLOSE_NORMAL, reason: str = "") -> None:
        """Close the connection. Idempotent; never raises for an already-closed socket."""
        ...


class StarletteWebSocket:
    """``WebSocketLike`` over an *accepted* Starlette WebSocket."""

    def __init__(self, ws: WebSocket) -> None:
        self._ws = ws

    async def receive_text(self) -> str:
        if self._ws.application_state is WebSocketState.DISCONNECTED:
            raise PeerClosed(reason="closed locally")
        try:
            message = await self._ws.receive()
        except (WebSocketDisconnect, RuntimeError, OSError) as exc:
            raise PeerClosed(getattr(exc, "code", None), "receive failed") from exc
        if message["type"] == "websocket.disconnect":
            raise PeerClosed(message.get("code"), message.get("reason") or "")
        text = message.get("text")
        if text is not None:
            return str(text)
        data = message.get("bytes")
        if data is None:
            return ""
        # Both carriers send text frames; tolerate a UTF-8 binary frame rather than fail.
        return bytes(data).decode("utf-8", errors="replace")

    async def send_text(self, data: str) -> None:
        if self._ws.application_state is WebSocketState.DISCONNECTED:
            raise PeerClosed(reason="closed locally")
        try:
            await self._ws.send_text(data)
        except (WebSocketDisconnect, RuntimeError, OSError) as exc:
            raise PeerClosed(getattr(exc, "code", None), "send failed") from exc

    async def close(self, code: int = CLOSE_NORMAL, reason: str = "") -> None:
        if self._ws.application_state is WebSocketState.DISCONNECTED:
            return
        try:
            await self._ws.close(code, reason)
        except (WebSocketDisconnect, RuntimeError, OSError):
            return


# --- frames --------------------------------------------------------------------------------


class MalformedPayload(ValueError):
    pass


def decode_payload(payload: object) -> bytes:
    """Strictly decode a base64 media payload (no whitespace, no non-alphabet bytes)."""
    if not isinstance(payload, str):
        raise MalformedPayload("media payload is not a string")
    try:
        return base64.b64decode(payload, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise MalformedPayload("media payload is not valid base64") from exc


def encode_payload(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def parse_message(text: str) -> JsonObject | None:
    """The JSON object in a carrier frame, or ``None`` if the frame is not a JSON object."""
    try:
        value = json.loads(text)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def field_of(message: JsonObject, obj: str, key: str) -> object:
    """``message[obj][key]`` if ``message[obj]`` is an object, else ``None``."""
    inner = message.get(obj)
    return inner.get(key) if isinstance(inner, dict) else None


def int_or_none(value: object) -> int | None:
    """Carriers send numbers as JSON numbers or decimal strings; anything else is ``None``."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            return None
    return None


def dumps(message: JsonObject) -> str:
    return json.dumps(message, separators=(",", ":"))


class OutboundFramer:
    """Normalises outbound audio to exact 20 ms mu-law frames.

    The engine already sends whole frames; this guards the carrier contract (Telnyx accepts
    chunks of 20 ms or more) against callers that do not. A partial remainder is held until
    more audio arrives; ``seal`` pads it with silence so a mark placed after it marks the
    end of everything sent so far rather than overtaking buffered audio.
    """

    def __init__(self, fmt: AudioFormat = MULAW_8K, frame_ms: int = FRAME_MS) -> None:
        self._fmt = fmt
        self._assembler = FrameAssembler(fmt, frame_ms)

    def push(self, frame: AudioFrame) -> list[AudioFrame]:
        if frame.format != self._fmt:
            raise ValueError(
                f"outbound audio must be {self._fmt.encoding} {self._fmt.sample_rate} Hz, "
                f"got {frame.format.encoding} {frame.format.sample_rate} Hz"
            )
        return self._assembler.push(frame.data)

    def seal(self) -> AudioFrame | None:
        return self._assembler.flush(pad=True)

    def reset(self) -> None:
        self._assembler.reset()

    @property
    def pending_bytes(self) -> int:
        return self._assembler.pending_bytes
