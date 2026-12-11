"""Run an ASGI app under a real uvicorn server on an ephemeral loopback port (tests only).

Needed where httpx's ASGI transport is not faithful: it buffers whole response bodies, so
streaming (SSE) and WebSockets need a real server."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import uvicorn
from starlette.types import ASGIApp


@asynccontextmanager
async def running_server(
    app: ASGIApp, *, server_cls: type[uvicorn.Server] = uvicorn.Server, **server_kwargs: object
) -> AsyncIterator[tuple[str, uvicorn.Server]]:
    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=0,
        lifespan="on",
        log_config=None,
        ws="websockets-sansio",
        timeout_graceful_shutdown=5,
    )
    server = server_cls(config, **server_kwargs)
    # Leave the test runner's signal handlers alone.
    server.capture_signals = contextlib.nullcontext  # type: ignore[method-assign,assignment]
    task = asyncio.create_task(server.serve())
    try:
        async with asyncio.timeout(20):
            while not server.started:
                if task.done():
                    task.result()
                    raise RuntimeError("server exited during startup")
                await asyncio.sleep(0.02)
        port = server.servers[0].sockets[0].getsockname()[1]
        yield f"127.0.0.1:{port}", server
    finally:
        server.should_exit = True
        async with asyncio.timeout(30):
            await task
