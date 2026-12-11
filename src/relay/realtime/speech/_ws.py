"""Client WebSocket sessions and bounded channels shared by the speech adapters.

``open_session`` owns one provider connection for the lifetime of an async context manager:

* the handshake has an explicit deadline and maps every failure to a typed
  ``ProviderError`` (401/403 not retryable; 429, 5xx and network failures retryable);
* one reader task drains the socket into the adapter's message handler. The handler may
  block (bounded downstream queues), which stops the reader, which stops reading the TCP
  socket: backpressure reaches the provider instead of growing memory;
* helper tasks (keepalives, timers) are spawned *through* the session, so every task the
  adapter creates is cancelled and awaited when the context manager exits, whatever the
  exit path;
* exit is bounded: tasks are cancelled, the close handshake gets ``close_timeout_s``, then
  the transport is aborted.

Credentials travel only in handshake headers. They are never logged: the session hands
``websockets`` a logger adapter that redacts every configured secret from debug output
(the library logs handshake headers at DEBUG), and error messages carry only status codes,
close codes and redacted provider text.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, Literal
from urllib.parse import urlsplit

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidStatus, InvalidURI

from relay.domain.errors import ProviderError, ProviderTimeout, RateLimited

log = logging.getLogger("relay.realtime.speech")

TASK_PREFIX = "relay-speech"
"""Every task created by the speech adapters is named ``relay-speech:<provider>:<role>``."""

_REDACTED = "[redacted]"
_MAX_PROVIDER_TEXT = 300


@dataclass(frozen=True, slots=True)
class WsOptions:
    open_timeout_s: float = 5.0
    """Deadline for TCP connect + TLS + HTTP upgrade."""
    close_timeout_s: float = 2.0
    """Deadline for the closing handshake before the transport is aborted."""
    send_timeout_s: float = 2.0
    """Deadline for one send to be accepted by the transport (write-buffer drain)."""
    ping_interval_s: float | None = 10.0
    ping_timeout_s: float | None = 10.0
    max_message_bytes: int = 4 * 1024 * 1024
    proxy: str | Literal[True] | None = True
    """``True`` honours the standard proxy environment variables; ``None`` disables proxies."""


@dataclass(frozen=True, slots=True)
class ConnectionEnded:
    """How the socket ended, as observed by the reader."""

    code: int | None
    """Close code received from the provider; ``None`` when the connection dropped without a
    close frame (TCP reset, ping timeout) or ended because of a local handler failure."""
    reason: str


type CloseClassifier = Callable[[ConnectionEnded], ProviderError]
type MessageHandler = Callable[[str | bytes], Awaitable[None]]
type EndHandler = Callable[[ConnectionEnded], None]


@dataclass(frozen=True, slots=True)
class SessionSpec:
    provider: str
    url: str
    headers: Mapping[str, str]
    secrets: Sequence[str] = ()
    options: WsOptions = field(default_factory=WsOptions)
    classify_close: CloseClassifier | None = None


def redact(text: str, secrets: Sequence[str]) -> str:
    for secret in secrets:
        if secret:
            text = text.replace(secret, _REDACTED)
    return text


def provider_text(value: object, secrets: Sequence[str] = ()) -> str:
    """Provider-supplied text made safe for messages and logs (bounded, redacted)."""
    text = value if isinstance(value, str) else json.dumps(value, default=str)
    return redact(text, secrets)[:_MAX_PROVIDER_TEXT]


def default_close_error(provider: str, ended: ConnectionEnded) -> ProviderError:
    """Generic RFC 6455 close-code mapping; adapters refine it with provider codes."""
    code = ended.code
    if code is None:
        detail = ended.reason or "connection lost without a close frame"
        return ProviderError(provider, detail, retryable=True)
    message = f"connection closed by provider (code {code}" + (
        f": {ended.reason})" if ended.reason else ")"
    )
    # 1002 protocol error, 1003 unsupported data, 1007 invalid payload, 1008 policy
    # violation, 1009 message too big: repeating the same session fails the same way.
    retryable = code not in {1002, 1003, 1007, 1008, 1009}
    return ProviderError(provider, message, retryable=retryable, provider_code=str(code))


class _RedactingLogger(logging.LoggerAdapter[logging.Logger]):
    """Logger handed to ``websockets``: formats eagerly and strips secrets."""

    def __init__(self, logger: logging.Logger, secrets: Sequence[str]) -> None:
        super().__init__(logger, {})
        self._secrets = tuple(s for s in secrets if s)

    def log(self, level: int, msg: object, *args: object, **kwargs: Any) -> None:
        if not self.isEnabledFor(level):
            return
        try:
            text = str(msg) % args if args else str(msg)
        except (TypeError, ValueError):
            text = " ".join(str(part) for part in (msg, *args))
        kwargs.pop("extra", None)
        self.logger.log(level, "%s", redact(text, self._secrets), **kwargs)


def _handshake_error(spec: SessionSpec, exc: BaseException) -> ProviderError:
    provider = spec.provider
    if isinstance(exc, InvalidStatus):
        response = exc.response
        status = response.status_code
        body = provider_text(response.body.decode("utf-8", "replace"), spec.secrets)
        detail = f"handshake rejected with HTTP {status}" + (f": {body}" if body else "")
        if status == 429:
            retry_after: float | None = None
            raw = response.headers.get("Retry-After")
            if raw is not None:
                with contextlib.suppress(ValueError):
                    retry_after = float(raw)
            return RateLimited(provider, detail, retry_after_s=retry_after)
        return ProviderError(
            provider,
            detail,
            status=status,
            retryable=status >= 500 or status in {408, 409},
        )
    if isinstance(exc, TimeoutError):
        return ProviderTimeout(
            provider,
            f"handshake did not complete within {spec.options.open_timeout_s:g}s",
            ambiguous=False,
        )
    if isinstance(exc, InvalidURI):
        return ProviderError(provider, "invalid provider URL", retryable=False)
    if isinstance(exc, InvalidHandshake):
        return ProviderError(provider, f"invalid handshake: {type(exc).__name__}", retryable=True)
    return ProviderError(provider, f"network error: {type(exc).__name__}", retryable=True)


class WsSession:
    """An open provider connection. Created only by ``open_session``."""

    def __init__(self, spec: SessionSpec, conn: ClientConnection) -> None:
        self._spec = spec
        self._conn = conn
        self._send_lock = asyncio.Lock()
        self._tasks: set[asyncio.Task[None]] = set()
        self._reader: asyncio.Task[None] | None = None
        self._ended: ConnectionEnded | None = None
        self._ended_event = asyncio.Event()
        self._shutting_down = False

    @property
    def provider(self) -> str:
        return self._spec.provider

    @property
    def ended(self) -> ConnectionEnded | None:
        """Set once the reader observed the end of the connection."""
        return self._ended

    def close_error(self, ended: ConnectionEnded | None = None) -> ProviderError:
        ended = ended or self._ended or ConnectionEnded(None, "connection closed")
        if self._spec.classify_close is not None:
            return self._spec.classify_close(ended)
        return default_close_error(self._spec.provider, ended)

    async def send_json(self, payload: Mapping[str, object]) -> None:
        await self._send(json.dumps(payload, separators=(",", ":")))

    async def send_bytes(self, data: bytes) -> None:
        await self._send(data)

    async def _send(self, data: str | bytes) -> None:
        if self._ended is not None:
            raise self.close_error()
        try:
            async with asyncio.timeout(self._spec.options.send_timeout_s):
                async with self._send_lock:
                    await self._conn.send(data)
        except TimeoutError:
            raise ProviderTimeout(
                self.provider,
                f"send not accepted within {self._spec.options.send_timeout_s:g}s",
                ambiguous=True,
            ) from None
        except ConnectionClosed as exc:
            raise self.close_error(_ended_from(exc)) from None

    def spawn(self, coro: Coroutine[Any, Any, None], role: str) -> asyncio.Task[None]:
        """Run ``coro`` for at most the lifetime of this session."""
        if self._shutting_down:
            coro.close()
            raise RuntimeError("session is shutting down")
        task = asyncio.create_task(coro, name=f"{TASK_PREFIX}:{self.provider}:{role}")
        self._tasks.add(task)
        task.add_done_callback(self._task_done)
        return task

    def _task_done(self, task: asyncio.Task[None]) -> None:
        self._tasks.discard(task)
        if not task.cancelled() and (exc := task.exception()) is not None:
            log.error(
                "speech helper task failed",
                extra={"provider": self.provider, "task": task.get_name()},
                exc_info=exc,
            )

    async def wait_ended(self, timeout_s: float) -> bool:
        """Wait until the provider closes the connection; ``False`` on timeout."""
        try:
            async with asyncio.timeout(timeout_s):
                await self._ended_event.wait()
        except TimeoutError:
            return False
        return True

    def _start_reader(self, on_message: MessageHandler, on_end: EndHandler) -> None:
        self._reader = asyncio.create_task(
            self._read(on_message, on_end), name=f"{TASK_PREFIX}:{self.provider}:reader"
        )

    def _mark_ended(self, ended: ConnectionEnded) -> None:
        if self._ended is None:
            self._ended = ended
            self._ended_event.set()

    async def _read(self, on_message: MessageHandler, on_end: EndHandler) -> None:
        try:
            while True:
                message = await self._conn.recv()
                await on_message(message)
        except ConnectionClosed as exc:
            ended = _ended_from(exc)
        except asyncio.CancelledError:
            self._mark_ended(ConnectionEnded(None, "closed locally"))
            raise
        except Exception:
            log.exception("speech message handler failed", extra={"provider": self.provider})
            ended = ConnectionEnded(None, "client failed to process a provider message")
        self._mark_ended(ended)
        if ended.code is not None:
            log.info(
                "provider closed speech connection",
                extra={"provider": self.provider, "code": ended.code},
            )
        on_end(ended)

    async def _shutdown(self) -> None:
        self._shutting_down = True
        tasks = [*self._tasks, *([self._reader] if self._reader is not None else [])]
        for task in tasks:
            task.cancel()
        try:
            if tasks:
                await asyncio.wait(tasks)
            with contextlib.suppress(Exception):
                async with asyncio.timeout(self._spec.options.close_timeout_s + 0.5):
                    await self._conn.close()
        finally:
            self._mark_ended(ConnectionEnded(None, "closed locally"))
            transport = self._conn.transport
            if transport is not None and not transport.is_closing():
                transport.abort()


def _ended_from(exc: ConnectionClosed) -> ConnectionEnded:
    if exc.rcvd is not None:
        return ConnectionEnded(int(exc.rcvd.code), exc.rcvd.reason)
    return ConnectionEnded(None, "connection lost without a close frame")


@asynccontextmanager
async def open_session(
    spec: SessionSpec, on_message: MessageHandler, on_end: EndHandler
) -> AsyncIterator[WsSession]:
    options = spec.options
    target = urlsplit(spec.url)
    try:
        conn = await connect(
            spec.url,
            additional_headers=dict(spec.headers),
            open_timeout=options.open_timeout_s,
            close_timeout=options.close_timeout_s,
            ping_interval=options.ping_interval_s,
            ping_timeout=options.ping_timeout_s,
            max_size=options.max_message_bytes,
            compression=None,
            proxy=options.proxy,
            user_agent_header="relay",
            logger=_RedactingLogger(log, spec.secrets),
        )
    except (OSError, TimeoutError, InvalidHandshake) as exc:
        error = _handshake_error(spec, exc)
        log.warning(
            "speech connection failed",
            extra={"provider": spec.provider, "host": target.hostname, "error": error.message},
        )
        raise error from exc
    log.debug(
        "speech connection open",
        extra={"provider": spec.provider, "host": target.hostname, "path": target.path},
    )
    session = WsSession(spec, conn)
    session._start_reader(on_message, on_end)
    try:
        yield session
    finally:
        await session._shutdown()


class ChannelClosed(Exception):
    """Raised by ``Channel.get`` once a channel is closed and drained."""


class Channel[T]:
    """Bounded single-consumer queue with an out-of-band terminal state.

    ``put`` waits for space (this is the backpressure path from consumer to socket reader)
    and returns ``False`` without blocking once the channel is closed. ``close`` is
    synchronous and idempotent; ``final`` is appended even when the queue is full so a
    terminal event can always be delivered, and ``discard=True`` drops undelivered items so
    nothing more is yielded (the guarantee ``SynthesisStream.cancel`` relies on).
    """

    def __init__(self, capacity: int) -> None:
        if capacity < 1:
            raise ValueError("capacity must be positive")
        self._items: deque[T] = deque()
        self._capacity = capacity
        self._closed = False
        self._error: BaseException | None = None
        self._readable = asyncio.Event()
        self._writable = asyncio.Event()
        self._writable.set()

    @property
    def closed(self) -> bool:
        return self._closed

    def __len__(self) -> int:
        return len(self._items)

    async def put(self, item: T) -> bool:
        while True:
            if self._closed:
                return False
            if len(self._items) < self._capacity:
                self._items.append(item)
                self._readable.set()
                if len(self._items) >= self._capacity:
                    self._writable.clear()
                return True
            await self._writable.wait()

    def close(
        self, *, final: T | None = None, error: BaseException | None = None, discard: bool = False
    ) -> None:
        if self._closed:
            return
        self._closed = True
        self._error = error
        if discard:
            self._items.clear()
        if final is not None:
            self._items.append(final)
        self._readable.set()
        self._writable.set()

    async def get(self) -> T:
        while True:
            if self._items:
                item = self._items.popleft()
                if len(self._items) < self._capacity:
                    self._writable.set()
                if not self._items and not self._closed:
                    self._readable.clear()
                return item
            if self._closed:
                error, self._error = self._error, None
                if error is not None:
                    raise error
                raise ChannelClosed
            await self._readable.wait()

    def __aiter__(self) -> AsyncIterator[T]:
        return self

    async def __anext__(self) -> T:
        try:
            return await self.get()
        except ChannelClosed:
            raise StopAsyncIteration from None
