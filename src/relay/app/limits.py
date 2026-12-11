"""Request-body size limits, enforced before any handler reads the body.

Webhook signatures and OIDC bearer tokens can only be checked after the body has been
parsed: a Twilio signature covers the form fields, a Telnyx signature the raw body, and
FastAPI reads and parses a JSON body before it resolves the dependency that validates the
token. Starlette's urlencoded form parser and FastAPI's JSON body both buffer the whole body
in memory, so without a bound an unauthenticated client can stream an arbitrarily large body
into an API replica -- the process that also hosts live calls.

``BodyLimit`` is a pure ASGI middleware. It refuses a declared ``Content-Length`` above the
limit without reading anything, and counts the bytes of chunked bodies as the application
pulls them, failing the read at the limit. Either way the client gets ``413`` with the
operator API's error envelope and ``Connection: close`` (the rest of the body is never
read). Once the limit trips, whatever the application makes of the failed read (FastAPI
turns body errors into a 400, a webhook route may turn them into anything) is discarded, so
the answer is always 413.

Limits are chosen per route by method and path: most bodies Relay accepts are small (a
carrier or SMS callback is a few KiB; operator commands are small JSON), a few are not.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass

from starlette.datastructures import Headers
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from relay.app.errors import error_response


@dataclass(frozen=True, slots=True)
class RouteLimit:
    method: str
    path: re.Pattern[str]
    max_bytes: int


class _BodyTooLarge(Exception):
    pass


class BodyLimit:
    def __init__(
        self, app: ASGIApp, *, default_bytes: int, routes: Sequence[RouteLimit] = ()
    ) -> None:
        self._app = app
        self._default = default_bytes
        self._routes = tuple(routes)

    def limit_for(self, method: str, path: str) -> int:
        for route in self._routes:
            if route.method == method and route.path.fullmatch(path):
                return route.max_bytes
        return self._default

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        limit = self.limit_for(scope["method"], scope["path"])
        declared = _content_length(scope)
        if declared is not None and declared > limit:
            await _refuse(scope, receive, send, limit)
            return

        received = 0
        exceeded = False
        started = False

        async def limited_receive() -> Message:
            nonlocal received, exceeded
            if exceeded:
                raise _BodyTooLarge
            message = await receive()
            if message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > limit:
                    exceeded = True
                    raise _BodyTooLarge
            return message

        async def guarded_send(message: Message) -> None:
            nonlocal started
            if exceeded and not started:
                return  # the application's reaction to the failed read; 413 replaces it
            if message["type"] == "http.response.start":
                started = True
            await send(message)

        try:
            await self._app(scope, limited_receive, guarded_send)
        except Exception:
            # Any failure after the limit tripped is a consequence of the refused body.
            if not exceeded or started:
                raise
        if exceeded and not started:
            await _refuse(scope, receive, send, limit)


async def _refuse(scope: Scope, receive: Receive, send: Send, limit: int) -> None:
    response = error_response(
        413,
        "payload_too_large",
        f"request body exceeds the {_human(limit)} limit for this endpoint",
        {"max_bytes": limit},
        headers={"Connection": "close"},
    )
    await response(scope, receive, send)


def _content_length(scope: Scope) -> int | None:
    value = Headers(scope=scope).get("content-length")
    if value is None or not value.isdigit():
        # A malformed Content-Length never reaches the application (the HTTP parser rejects
        # it); without one, the streamed count applies.
        return None
    return int(value)


def _human(size: int) -> str:
    if size % (1024 * 1024) == 0:
        return f"{size // (1024 * 1024)} MiB"
    if size % 1024 == 0:
        return f"{size // 1024} KiB"
    return f"{size} bytes"


__all__ = ["BodyLimit", "RouteLimit"]
