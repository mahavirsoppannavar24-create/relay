"""Behaviour common to both carrier transports: the serialised send path, the stop/close
state machine and idempotent hangup. Subclasses supply the carrier's wire format and the
inbound event loop."""

from __future__ import annotations

import asyncio
import logging
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Awaitable, Callable

from relay.domain.errors import TransportClosed
from relay.domain.jsontypes import JsonObject
from relay.observability import names
from relay.observability.instruments import counter
from relay.realtime.audio import AudioFrame
from relay.realtime.protocols import CallInfo, StopReason, StreamStopped, TransportEvent
from relay.realtime.transports._wire import (
    CLOSE_NORMAL,
    OutboundFramer,
    PeerClosed,
    WebSocketLike,
    dumps,
    encode_payload,
)

log = logging.getLogger(__name__)

type EndCall = Callable[[str], Awaitable[None]]
"""Ends the call with the given carrier call id (REST; see ``transports.rest``)."""


class CarrierTransport(ABC):
    """Shared state machine.

    Send path: every outbound operation takes ``_send_lock`` *before* touching the framer or
    the socket. ``asyncio.Lock`` grants waiters in FIFO order, and each public send method
    reaches ``acquire`` without suspending first, so the order in which callers invoke
    ``send_audio``/``send_mark``/``clear`` is the order of the bytes on the wire -- including
    when one ``send_audio`` expands into several 20 ms messages and a concurrent ``send_mark``
    must not land between them.

    Lifecycle flags (all transitions one-way):
    ``_send_closed``   sends raise ``TransportClosed`` (after stop is observed or close()).
    ``_carrier_stopped`` the carrier said the stream is over (``stop``); the call has ended.
    ``_stop_emitted``  ``StreamStopped`` was produced (exactly once per transport).
    ``_closed``        we closed the socket.
    """

    carrier_name: str = ""

    def __init__(self, ws: WebSocketLike, call: CallInfo, *, end_call: EndCall) -> None:
        self._ws = ws
        self._call = call
        self._end_call = end_call
        self._framer = OutboundFramer(call.outbound_format)
        self._send_lock = asyncio.Lock()
        self._hangup_lock = asyncio.Lock()
        self._send_closed = False
        self._carrier_stopped = False
        self._stop_emitted = False
        self._closed = False
        self._hangup_requested = False
        self._hangup_done = False
        self._events_claimed = False

    # --- MediaTransport surface ------------------------------------------------------------

    @property
    def carrier(self) -> str:
        return self.carrier_name

    @property
    def call(self) -> CallInfo:
        return self._call

    def events(self) -> AsyncIterator[TransportEvent]:
        if self._events_claimed:
            raise RuntimeError("events() may be iterated only once per transport")
        self._events_claimed = True
        return self._event_stream()

    async def send_audio(self, frame: AudioFrame) -> None:
        async with self._send_lock:
            self._check_open()
            for out in self._framer.push(frame):
                await self._send_locked(self._media_message(encode_payload(out.data)))

    async def send_mark(self, name: str) -> None:
        async with self._send_lock:
            self._check_open()
            tail = self._framer.seal()
            if tail is not None:
                await self._send_locked(self._media_message(encode_payload(tail.data)))
            await self._send_locked(self._mark_message(name))

    async def clear(self) -> None:
        async with self._send_lock:
            self._check_open()
            self._framer.reset()
            await self._send_locked(self._clear_message())

    async def hangup(self) -> None:
        """End the call (not only the stream). Idempotent and safe to call concurrently.

        If the carrier already reported ``stop`` the call is over and no request is made. If
        the REST request fails the socket is still closed (media must stop either way) and
        the error propagates; a later ``hangup()`` retries the request.
        """
        async with self._hangup_lock:
            if self._hangup_done:
                return
            self._hangup_requested = True
            try:
                if not self._carrier_stopped:
                    await self._end_call(self._call.call_id)
                self._hangup_done = True
            finally:
                await self.close()

    async def close(self) -> None:
        self._send_closed = True
        if self._closed:
            return
        self._closed = True
        self._framer.reset()
        await self._ws.close(CLOSE_NORMAL)

    async def _abort(self, code: int, reason: str) -> None:
        """Close the socket with a specific close code (stream-level failure)."""
        self._send_closed = True
        if self._closed:
            return
        self._closed = True
        self._framer.reset()
        await self._ws.close(code, reason)

    # --- for subclasses --------------------------------------------------------------------

    @abstractmethod
    def _event_stream(self) -> AsyncIterator[TransportEvent]: ...

    @abstractmethod
    def _media_message(self, payload_b64: str) -> JsonObject: ...

    @abstractmethod
    def _mark_message(self, name: str) -> JsonObject: ...

    @abstractmethod
    def _clear_message(self) -> JsonObject: ...

    def _check_open(self) -> None:
        if self._send_closed:
            raise TransportClosed(
                f"{self.carrier_name} media stream for {self._call.call_id} is closed"
            )

    async def _send_locked(self, message: JsonObject) -> None:
        try:
            await self._ws.send_text(dumps(message))
        except PeerClosed as exc:
            self._send_closed = True
            raise TransportClosed(
                f"{self.carrier_name} media stream for {self._call.call_id} closed while sending"
            ) from exc

    def _stopped(self, reason: StopReason, detail: str = "") -> StreamStopped | None:
        """The one ``StreamStopped`` for this transport, or ``None`` if already produced."""
        if self._stop_emitted:
            return None
        self._stop_emitted = True
        self._send_closed = True
        return StreamStopped(reason, detail)

    def _carrier_stop(self) -> StreamStopped | None:
        self._carrier_stopped = True
        if self._hangup_requested:
            return self._stopped(StopReason.LOCAL_HANGUP, "stop after local hangup")
        # Relay's streams end only with the call (bidirectional Twilio streams cannot be
        # stopped any other way; Relay never issues Telnyx streaming_stop), and a hangup we
        # did not request came from the caller's side.
        return self._stopped(StopReason.CALLER_HANGUP, "carrier sent stop")

    def _socket_lost(self, exc: PeerClosed) -> StreamStopped | None:
        if self._hangup_requested:
            return self._stopped(StopReason.LOCAL_HANGUP, "socket closed after local hangup")
        if self._closed:
            return self._stopped(StopReason.LOCAL_HANGUP, "transport closed locally")
        return self._stopped(
            StopReason.TRANSPORT_LOST, f"websocket closed without stop (code={exc.code})"
        )

    def _count_dropped(self, reason: str) -> None:
        counter(names.M_INBOUND_FRAMES_DROPPED).add(
            1, {names.ATTR_CARRIER: self.carrier_name, names.ATTR_REASON: reason}
        )
