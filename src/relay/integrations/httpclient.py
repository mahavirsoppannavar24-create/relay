"""Shared HTTP client construction and provider error mapping.

Every provider adapter talks HTTP through ``ProviderHttp`` so that timeouts, error
classification and credential redaction are decided once. The classification is what the
outbox dispatcher and the workflow activities act on, so it is conservative about the one
property that matters for non-idempotent requests -- whether the request may have taken
effect:

* the connection was never established (connect error/timeout, pool exhaustion): the
  request was not sent -> ``retryable``, not ambiguous;
* the request was (possibly partially) written and then the exchange failed (write/read
  timeout, connection reset, malformed response): the provider may have acted on it ->
  ``ambiguous``;
* a response arrived: 429 -> ``RateLimited``; 408 -> retryable; other 4xx -> permanent;
  5xx -> retryable. For non-idempotent methods a 502/504 is additionally ``ambiguous``: a
  gateway reporting that the origin did not answer in time says nothing about whether the
  origin processed the request.

Error messages carry the method, the URL path (never the query string, which may contain
phone numbers or e-mail addresses), the status and a truncated provider message, with every
configured secret replaced by ``[redacted]``.
"""

from __future__ import annotations

import email.utils
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC
from typing import Any

import httpx

from relay.domain.errors import ProviderError, ProviderTimeout, RateLimited

_IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "PUT", "DELETE"})
_GATEWAY_AMBIGUOUS = frozenset({502, 504})
_MAX_DETAIL_CHARS = 300

type ErrorParser = Callable[[httpx.Response], tuple[str | None, str]]
"""Extracts ``(provider_code, message)`` from an error response body."""


@dataclass(frozen=True, slots=True)
class HttpTimeouts:
    """Explicit per-phase timeouts (seconds). ``read`` bounds the wait for each chunk of the
    response, so it is effectively the provider's processing deadline."""

    connect: float = 5.0
    read: float = 15.0
    write: float = 10.0
    pool: float = 5.0

    def to_httpx(self) -> httpx.Timeout:
        return httpx.Timeout(connect=self.connect, read=self.read, write=self.write, pool=self.pool)

    @property
    def worst_case_s(self) -> float:
        """Upper bound for one request/response exchange of a small body."""
        return self.connect + self.write + self.read + self.pool


def create_client(
    *,
    timeouts: HttpTimeouts,
    base_url: str = "",
    headers: Mapping[str, str] | None = None,
    auth: httpx.Auth | tuple[str, str] | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    max_connections: int = 20,
) -> httpx.AsyncClient:
    """An ``httpx.AsyncClient`` with explicit timeouts and bounded connection pool.

    ``transport`` exists for contract tests (``httpx.MockTransport``); production code
    passes nothing. Redirects are not followed: none of the provider APIs used here
    redirect, and following one would silently re-send a POST body elsewhere.
    """
    return httpx.AsyncClient(
        base_url=base_url,
        headers=dict(headers or {}),
        auth=auth,
        timeout=timeouts.to_httpx(),
        limits=httpx.Limits(
            max_connections=max_connections, max_keepalive_connections=max_connections
        ),
        transport=transport,
        follow_redirects=False,
    )


def redact(text: str, secrets: Iterable[str]) -> str:
    for secret in secrets:
        if secret and len(secret) >= 4:
            text = text.replace(secret, "[redacted]")
    return text


def parse_retry_after(value: str | None, *, now: float | None = None) -> float | None:
    """Seconds to wait from a ``Retry-After`` header (delta-seconds or HTTP-date)."""
    if not value:
        return None
    value = value.strip()
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        when = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    current = now if now is not None else time.time()
    return max(0.0, when.timestamp() - current)


def default_error_parser(response: httpx.Response) -> tuple[str | None, str]:
    try:
        data = response.json()
    except ValueError:
        return None, response.text
    if isinstance(data, dict):
        code = data.get("code") or data.get("ErrorCode")
        message = data.get("message") or data.get("UserMessage") or data.get("error")
        return (str(code) if code is not None else None), str(message or data)
    return None, str(data)


class ProviderHttp:
    """One provider's HTTP access: shared client + uniform error mapping + redaction."""

    def __init__(
        self,
        provider: str,
        client: httpx.AsyncClient,
        *,
        secrets: Iterable[str] = (),
        error_parser: ErrorParser = default_error_parser,
        permanent_codes: frozenset[str] = frozenset(),
    ) -> None:
        self.provider = provider
        self.client = client
        self._secrets = tuple(s for s in secrets if s)
        self._error_parser = error_parser
        self._permanent_codes = permanent_codes

    def _describe(self, method: str, url: httpx.URL | str) -> str:
        path = httpx.URL(str(url)).path
        return redact(f"{method} {path}", self._secrets)

    async def request(
        self,
        method: str,
        url: str,
        *,
        expected: Iterable[int] = (200, 201, 202, 204),
        idempotent: bool | None = None,
        **kwargs: Any,
    ) -> httpx.Response:
        """Send one request; return the response if its status is in ``expected``.

        Raises ``ProviderError`` (or ``ProviderTimeout`` / ``RateLimited``) classified as
        described in the module docstring. ``idempotent`` overrides the method-based default
        when the caller knows better (e.g. a POST guarded by a provider-side dedup key).
        """
        method = method.upper()
        is_idempotent = method in _IDEMPOTENT_METHODS if idempotent is None else idempotent
        where = self._describe(method, url)
        try:
            response = await self.client.request(method, url, **kwargs)
        except (httpx.ConnectTimeout, httpx.PoolTimeout) as exc:
            raise ProviderTimeout(
                self.provider, f"{where}: {type(exc).__name__} (request not sent)", ambiguous=False
            ) from exc
        except httpx.ConnectError as exc:
            raise ProviderError(
                self.provider,
                f"{where}: connection failed (request not sent): {self._clean(exc)}",
                retryable=True,
            ) from exc
        except (httpx.WriteTimeout, httpx.ReadTimeout) as exc:
            raise ProviderTimeout(
                self.provider,
                f"{where}: {type(exc).__name__} after the request was sent",
                ambiguous=not is_idempotent,
            ) from exc
        except (httpx.ReadError, httpx.WriteError, httpx.RemoteProtocolError) as exc:
            raise ProviderError(
                self.provider,
                f"{where}: connection lost mid-exchange: {self._clean(exc)}",
                retryable=True,
                ambiguous=not is_idempotent,
            ) from exc
        except httpx.TimeoutException as exc:  # any other timeout phase: assume sent
            raise ProviderTimeout(
                self.provider, f"{where}: {type(exc).__name__}", ambiguous=not is_idempotent
            ) from exc
        except httpx.HTTPError as exc:
            # LocalProtocolError, UnsupportedProtocol, InvalidURL...: raised while building
            # or sending the request line, i.e. before the provider could act on it.
            raise ProviderError(
                self.provider, f"{where}: request failed: {self._clean(exc)}", retryable=False
            ) from exc

        if response.status_code in set(expected):
            return response
        raise self._status_error(response, where, is_idempotent)

    def _clean(self, exc: BaseException) -> str:
        return redact(str(exc), self._secrets)[:_MAX_DETAIL_CHARS]

    def _status_error(
        self, response: httpx.Response, where: str, idempotent: bool
    ) -> ProviderError:
        status = response.status_code
        try:
            code, message = self._error_parser(response)
        except Exception:  # a malformed error body must not mask the status
            code, message = None, ""
        detail = redact(message, self._secrets)[:_MAX_DETAIL_CHARS]
        text = f"{where}: HTTP {status}" + (f" code {code}" if code else "") + f": {detail}"
        if status == 429:
            return RateLimited(
                self.provider,
                text,
                retry_after_s=parse_retry_after(response.headers.get("retry-after")),
            )
        if code is not None and code in self._permanent_codes:
            return ProviderError(self.provider, text, status=status, provider_code=code)
        if status == 408:
            return ProviderError(
                self.provider, text, status=status, retryable=True, provider_code=code
            )
        if 400 <= status < 500:
            return ProviderError(self.provider, text, status=status, provider_code=code)
        if status >= 500:
            ambiguous = (not idempotent) and status in _GATEWAY_AMBIGUOUS
            return ProviderError(
                self.provider,
                text,
                status=status,
                retryable=True,
                ambiguous=ambiguous,
                provider_code=code,
            )
        # 1xx/2xx/3xx that the caller did not expect: the provider did something we do not
        # understand. For a non-idempotent request it may have taken effect.
        return ProviderError(
            self.provider,
            text,
            status=status,
            retryable=False,
            ambiguous=not idempotent,
            provider_code=code,
        )
