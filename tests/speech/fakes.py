"""Fake provider WebSocket servers for contract tests (test fixtures only).

Each test scripts the provider side with messages built from the providers' documented
message formats (Deepgram ``/v1/listen`` AsyncAPI, AssemblyAI v3 message sequence,
ElevenLabs multi-stream-input AsyncAPI, Cartesia ``/tts/websocket`` AsyncAPI). The server
listens on 127.0.0.1 with an ephemeral port and records every handshake and client message
so tests can assert on what the adapters send.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from http import HTTPStatus
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit

import pytest
from websockets.asyncio.server import Server, ServerConnection, serve
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosed
from websockets.http11 import Request, Response

from relay.realtime.speech._ws import TASK_PREFIX, WsOptions

TEST_WS = WsOptions(
    open_timeout_s=2.0,
    close_timeout_s=0.5,
    send_timeout_s=1.0,
    ping_interval_s=None,
    ping_timeout_s=None,
    proxy=None,
)
RECV_TIMEOUT_S = 3.0


@dataclass
class Peer:
    """The provider's view of one client connection."""

    ws: ServerConnection
    path: str
    query: dict[str, str]
    headers: Headers
    received: list[str | bytes] = field(default_factory=list)

    async def recv(self, timeout_s: float = RECV_TIMEOUT_S) -> str | bytes:
        async with asyncio.timeout(timeout_s):
            message = await self.ws.recv()
        self.received.append(message)
        return message

    async def recv_json(self, timeout_s: float = RECV_TIMEOUT_S) -> dict[str, Any]:
        """Next text message, skipping binary audio."""
        while True:
            message = await self.recv(timeout_s)
            if isinstance(message, str):
                decoded = json.loads(message)
                assert isinstance(decoded, dict)
                return decoded

    async def recv_until(
        self, predicate: Callable[[dict[str, Any]], bool], timeout_s: float = RECV_TIMEOUT_S
    ) -> dict[str, Any]:
        async with asyncio.timeout(timeout_s):
            while True:
                message = await self.recv_json(timeout_s)
                if predicate(message):
                    return message

    async def send_json(self, payload: dict[str, Any]) -> None:
        await self.ws.send(json.dumps(payload))

    async def close(self, code: int = 1000, reason: str = "") -> None:
        await self.ws.close(code, reason)

    def abort(self) -> None:
        """Drop the TCP connection without a close frame."""
        transport = self.ws.transport
        assert transport is not None
        transport.abort()

    async def drain_until_closed(self) -> None:
        """Keep reading (and recording) until the client closes the connection."""
        with contextlib.suppress(ConnectionClosed, TimeoutError):
            while True:
                await self.recv(timeout_s=10.0)

    def json_messages(self) -> list[dict[str, Any]]:
        return [json.loads(m) for m in self.received if isinstance(m, str)]

    def audio_messages(self) -> list[bytes]:
        return [m for m in self.received if isinstance(m, bytes)]


type Script = Callable[[Peer], Awaitable[None]]


class FakeProviderServer:
    def __init__(
        self,
        script: Script | None = None,
        *,
        reject: tuple[int, str] | None = None,
        reject_headers: dict[str, str] | None = None,
    ) -> None:
        self._script = script
        self._reject = reject
        self._reject_headers = reject_headers or {}
        self._server: Server | None = None
        self.peers: list[Peer] = []
        self.requests: list[Request] = []
        self.connected = asyncio.Event()
        self.script_errors: list[BaseException] = []

    @property
    def url(self) -> str:
        assert self._server is not None
        port = self._server.sockets[0].getsockname()[1]
        return f"ws://127.0.0.1:{port}"

    def _process_request(self, connection: ServerConnection, request: Request) -> Response | None:
        self.requests.append(request)
        if self._reject is None:
            return None
        status, body = self._reject
        response = connection.respond(HTTPStatus(status), body)
        for name, value in self._reject_headers.items():
            response.headers[name] = value
        return response

    async def _handle(self, ws: ServerConnection) -> None:
        request = ws.request
        assert request is not None
        target = urlsplit(request.path)
        query = {k: v[-1] for k, v in parse_qs(target.query).items()}
        peer = Peer(ws=ws, path=target.path, query=query, headers=request.headers)
        self.peers.append(peer)
        self.connected.set()
        if self._script is None:
            await peer.drain_until_closed()
            return
        try:
            await self._script(peer)
        except ConnectionClosed:
            pass
        except BaseException as exc:
            self.script_errors.append(exc)
            raise

    async def __aenter__(self) -> FakeProviderServer:
        self._server = await serve(
            self._handle,
            "127.0.0.1",
            0,
            process_request=self._process_request,
            compression=None,
            ping_interval=None,
            close_timeout=0.5,
        )
        return self

    async def __aexit__(self, *exc: object) -> None:
        assert self._server is not None
        self._server.close()
        await self._server.wait_closed()
        assert not self.script_errors, f"fake server script failed: {self.script_errors!r}"


@contextlib.asynccontextmanager
async def silent_tcp_server() -> AsyncIterator[str]:
    """Accepts TCP connections and never answers the WebSocket upgrade."""
    writers: list[asyncio.StreamWriter] = []

    async def hold(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writers.append(writer)
        with contextlib.suppress(ConnectionError):
            await reader.read()

    server = await asyncio.start_server(hold, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        yield f"ws://127.0.0.1:{port}"
    finally:
        for writer in writers:
            writer.close()
        server.close()
        await server.wait_closed()


def adapter_tasks() -> list[asyncio.Task[Any]]:
    return [t for t in asyncio.all_tasks() if t.get_name().startswith(TASK_PREFIX) and not t.done()]


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def char_alignment(text: str, start_ms: int = 0, per_char_ms: int = 50) -> dict[str, Any]:
    """ElevenLabs-style per-character alignment, times relative to the chunk."""
    return {
        "chars": list(text),
        "charStartTimesMs": [start_ms + i * per_char_ms for i in range(len(text))],
        "charDurationsMs": [per_char_ms] * len(text),
    }


async def collect[T](iterator: AsyncIterator[T], timeout_s: float = RECV_TIMEOUT_S) -> list[T]:
    items: list[T] = []
    async with asyncio.timeout(timeout_s):
        async for item in iterator:
            items.append(item)
    return items


def approx(value: float) -> float:
    """``pytest.approx`` typed as the float it compares equal to, for event dataclasses."""
    return cast(float, pytest.approx(value))
