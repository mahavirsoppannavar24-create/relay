"""Live change stream for operators: PostgreSQL ``LISTEN relay_changes`` fanned out as
server-sent events on ``GET /v1/stream``.

Semantics (hints, not a log): a notification says *what* changed (kind, portfolio, entity id)
and the client re-reads it through the normal API. Delivery is therefore allowed to be lossy
as long as loss is *signalled*:

* each subscriber has a bounded queue; a subscriber that falls behind does not slow the
  listener or other subscribers -- its queue is emptied and replaced by one ``resync`` event,
  after which the client re-reads its views;
* when the LISTEN connection is lost, notifications committed meanwhile are gone, so every
  subscriber gets ``resync`` once the listener is back;
* a ``heartbeat`` event every 15 s keeps proxies from closing idle streams and lets clients
  detect a dead connection;
* the stream ends when the bearer token expires (``expired``) or the server shuts down
  (``shutdown``); clients reconnect with a fresh token and re-read.

Events are filtered by the subscriber's portfolio scope before they are queued.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import logging
import random
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from relay.storage.db import Connection, connect_single
from relay.storage.notify import CHANGES_CHANNEL, Change, ChangeKind, decode_change

log = logging.getLogger(__name__)

HEARTBEAT_S = 15.0
QUEUE_SIZE = 256
MAX_SUBSCRIBERS = 500
RETRY_MS = 3000


@dataclass(frozen=True, slots=True)
class StreamEvent:
    event: str
    data: dict[str, Any]


class Subscription:
    def __init__(self, portfolios: frozenset[str] | None, maxsize: int) -> None:
        self.portfolios = portfolios
        self.queue: asyncio.Queue[StreamEvent] = asyncio.Queue(maxsize)
        self.overflows = 0
        self.closed = False

    def offer(self, event: StreamEvent) -> None:
        if self.closed:
            return
        try:
            self.queue.put_nowait(event)
        except asyncio.QueueFull:
            # The client is too slow to keep up: everything queued is superseded by one
            # instruction to re-read. The queue is empty afterwards, so this cannot fail.
            while not self.queue.empty():
                self.queue.get_nowait()
            self.overflows += 1
            self.queue.put_nowait(StreamEvent("resync", {"reason": "overflow"}))

    def close(self, reason: str) -> None:
        if self.closed:
            return
        while not self.queue.empty():
            self.queue.get_nowait()
        self.queue.put_nowait(StreamEvent(reason, {}))
        self.closed = True


class ChangeHub:
    def __init__(self, *, queue_size: int = QUEUE_SIZE, max_subscribers: int = MAX_SUBSCRIBERS):
        self._queue_size = queue_size
        self._max = max_subscribers
        self._subs: set[Subscription] = set()
        self._ids = itertools.count(1)

    @property
    def subscribers(self) -> int:
        return len(self._subs)

    def subscribe(self, portfolios: frozenset[str] | None) -> Subscription | None:
        if len(self._subs) >= self._max:
            return None
        sub = Subscription(portfolios, self._queue_size)
        self._subs.add(sub)
        return sub

    def unsubscribe(self, sub: Subscription) -> None:
        self._subs.discard(sub)

    def publish(self, change: Change, portfolio_slug: str) -> None:
        event = StreamEvent(
            change.kind.value,
            {
                "kind": change.kind.value,
                "portfolio": portfolio_slug,
                "portfolio_id": str(change.portfolio_id),
                "id": change.entity_id,
                "detail": dict(change.detail),
                "seq": next(self._ids),
            },
        )
        for sub in list(self._subs):
            if sub.portfolios is None or portfolio_slug in sub.portfolios:
                sub.offer(event)

    def resync_all(self, reason: str) -> None:
        for sub in list(self._subs):
            sub.offer(StreamEvent("resync", {"reason": reason}))

    def close_all(self, reason: str = "shutdown") -> None:
        for sub in list(self._subs):
            sub.close(reason)


def format_event(event: StreamEvent, event_id: int | None = None) -> str:
    lines = []
    if event_id is not None:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event.event}")
    lines.append("data: " + json.dumps(event.data, separators=(",", ":"), ensure_ascii=False))
    return "\n".join(lines) + "\n\n"


async def event_stream(
    sub: Subscription,
    *,
    expires_at: datetime,
    heartbeat_s: float = HEARTBEAT_S,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> AsyncIterator[str]:
    """The text/event-stream body for one subscriber."""
    counter = itertools.count(1)
    yield f"retry: {RETRY_MS}\n\n"
    yield format_event(StreamEvent("ready", {"heartbeat_s": heartbeat_s}), next(counter))
    while True:
        remaining = (expires_at - now()).total_seconds()
        if remaining <= 0:
            yield format_event(StreamEvent("expired", {}), next(counter))
            return
        try:
            async with asyncio.timeout(min(heartbeat_s, remaining)):
                event = await sub.queue.get()
        except TimeoutError:
            if (expires_at - now()).total_seconds() > 0:
                yield format_event(StreamEvent("heartbeat", {}), next(counter))
            continue
        yield format_event(event, next(counter))
        if event.event in ("shutdown", "expired"):
            return


ChangeHook = Callable[[Change], None]


class ChangeListener:
    """Holds one dedicated connection in LISTEN and feeds the hub. Reconnects with backoff;
    after any reconnect every subscriber is told to resync."""

    def __init__(
        self,
        dsn: str,
        hub: ChangeHub,
        *,
        hooks: tuple[ChangeHook, ...] = (),
        keepalive_s: float = 30.0,
        backoff_max_s: float = 30.0,
        backlog: int = 10_000,
    ) -> None:
        self._dsn = dsn
        self._hub = hub
        self._hooks = hooks
        self._keepalive = keepalive_s
        self._backoff_max = backoff_max_s
        self._backlog = backlog
        self._slugs: dict[uuid.UUID, str] = {}
        self.listening = asyncio.Event()
        self.connections = 0
        self.backend_pid: int | None = None

    async def run(self, stop: asyncio.Event) -> None:
        failures = 0
        while not stop.is_set():
            try:
                await self._session(stop)
                failures = 0
            except Exception as exc:
                failures += 1
                log.warning(
                    "change listener connection lost",
                    extra={"error": type(exc).__name__, "failures": failures},
                )
            self.listening.clear()
            if stop.is_set():
                return
            delay = min(self._backoff_max, 0.5 * 2 ** min(failures, 6)) * random.uniform(0.8, 1.2)  # noqa: S311
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(delay):
                    await stop.wait()

    async def _session(self, stop: asyncio.Event) -> None:
        conn: Connection = await connect_single(self._dsn)
        # ``None`` in the inbox wakes the loop to re-check stop/lost; the extra slot keeps
        # room for that wake-up even when notifications filled the backlog.
        inbox: asyncio.Queue[str | None] = asyncio.Queue(self._backlog + 1)
        lost = asyncio.Event()
        overflowed = False

        def wake() -> None:
            with contextlib.suppress(asyncio.QueueFull):
                inbox.put_nowait(None)

        def on_notify(_conn: Any, _pid: int, _channel: str, payload: str) -> None:
            nonlocal overflowed
            if inbox.qsize() >= self._backlog:
                overflowed = True
                return
            inbox.put_nowait(payload)

        def on_terminated(_conn: Any) -> None:
            lost.set()
            wake()

        async def watch_stop() -> None:
            await stop.wait()
            wake()

        watcher = asyncio.create_task(watch_stop())
        try:
            conn.add_termination_listener(on_terminated)
            await conn.add_listener(CHANGES_CHANNEL, on_notify)
            self.backend_pid = conn.get_server_pid()
            for row in await conn.fetch("SELECT id, slug FROM portfolios"):
                self._slugs[row["id"]] = row["slug"]
            self.connections += 1
            if self.connections > 1:
                self._hub.resync_all("listener_reconnected")
            self.listening.set()
            while not stop.is_set() and not lost.is_set():
                try:
                    async with asyncio.timeout(self._keepalive):
                        payload = await inbox.get()
                except TimeoutError:
                    # Idle: prove the connection is alive (a silently dead TCP connection
                    # would otherwise swallow notifications forever).
                    async with asyncio.timeout(5):
                        await conn.fetchval("SELECT 1")
                    continue
                if overflowed:
                    overflowed = False
                    self._hub.resync_all("listener_backlog")
                if payload is not None:
                    await self._dispatch(conn, payload)
            if lost.is_set():
                raise ConnectionError("LISTEN connection terminated")
        finally:
            watcher.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await watcher
            with contextlib.suppress(Exception):
                await conn.close(timeout=5)

    async def _dispatch(self, conn: Connection, payload: str) -> None:
        try:
            change = decode_change(payload)
        except (ValueError, KeyError) as exc:
            log.warning("malformed change notification", extra={"error": type(exc).__name__})
            return
        slug = self._slugs.get(change.portfolio_id)
        if slug is None:
            slug = await conn.fetchval(
                "SELECT slug FROM portfolios WHERE id = $1", change.portfolio_id
            )
            if slug is None:
                return
            self._slugs[change.portfolio_id] = slug
        for hook in self._hooks:
            try:
                hook(change)
            except Exception:
                log.exception("change hook failed")
        self._hub.publish(change, slug)


def policy_invalidation_hook(invalidate: Callable[[uuid.UUID], None]) -> ChangeHook:
    def hook(change: Change) -> None:
        if change.kind is ChangeKind.POLICY:
            invalidate(change.portfolio_id)

    return hook
