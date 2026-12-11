"""``BodyLimit`` in isolation: per-route limits, the declared and streamed paths, and that the
answer is 413 whatever the application makes of the refused read."""

from __future__ import annotations

import asyncio
import contextlib
import re
from collections.abc import AsyncIterator

import httpx
import pytest
from starlette.requests import Request
from starlette.types import ASGIApp, Receive, Scope, Send

from relay.app.limits import BodyLimit, RouteLimit

LIMITS = (RouteLimit("POST", re.compile(r"/big/[^/]+"), 1000),)


def client(app: BodyLimit) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t")


async def echo_size(scope: Scope, receive: Receive, send: Send) -> None:
    body = await Request(scope, receive).body()
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": str(len(body)).encode()})


async def swallow_errors(scope: Scope, receive: Receive, send: Send) -> None:
    """A handler that turns any failure into a success (as a careless webhook route might)."""
    with contextlib.suppress(Exception):
        await Request(scope, receive).body()
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": b"ok"})


async def read_in_task_group(scope: Scope, receive: Receive, send: Send) -> None:
    async with asyncio.TaskGroup() as tg:
        tg.create_task(Request(scope, receive).body())
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": b"ok"})


def test_limit_selection_by_method_and_path() -> None:
    limit = BodyLimit(echo_size, default_bytes=100, routes=LIMITS)
    assert limit.limit_for("POST", "/big/x") == 1000
    assert limit.limit_for("PUT", "/big/x") == 100
    assert limit.limit_for("POST", "/big/x/y") == 100
    assert limit.limit_for("POST", "/other") == 100


async def chunks(total: int, size: int = 64) -> AsyncIterator[bytes]:
    for _ in range(total // size):
        yield b"a" * size


@pytest.mark.parametrize("handler", [echo_size, swallow_errors, read_in_task_group])
async def test_over_the_limit_is_413_whatever_the_handler_does(handler: ASGIApp) -> None:
    app = BodyLimit(handler, default_bytes=100, routes=LIMITS)
    async with client(app) as c:
        for content in (b"a" * 101, chunks(640)):
            r = await c.post("/x", content=content)
            assert r.status_code == 413
            body = r.json()
            assert body["code"] == "payload_too_large"
            assert body["details"] == {"max_bytes": 100}
            assert r.headers["connection"] == "close"


async def test_at_the_limit_and_route_overrides_pass() -> None:
    app = BodyLimit(echo_size, default_bytes=100, routes=LIMITS)
    async with client(app) as c:
        assert (await c.post("/x", content=b"a" * 100)).text == "100"
        assert (await c.post("/x", content=chunks(64))).text == "64"
        assert (await c.post("/big/1", content=b"a" * 1000)).text == "1000"
        assert (await c.post("/big/1", content=b"a" * 1001)).status_code == 413
        assert (await c.get("/x")).text == "0"


async def test_unrelated_failures_are_not_masked() -> None:
    async def broken(scope: Scope, receive: Receive, send: Send) -> None:
        raise RuntimeError("bug")

    app = BodyLimit(broken, default_bytes=100)
    async with client(app) as c:
        with pytest.raises(RuntimeError, match="bug"):
            await c.post("/x", content=b"small")
