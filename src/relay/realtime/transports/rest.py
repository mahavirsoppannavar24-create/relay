"""Carrier REST call control used by the transports and the admission routes.

Only the operations Relay needs: end a call (both carriers) and, for Telnyx, answer with a
media stream, speak, and reject. Every request has explicit timeouts. Retries are bounded and
limited to operations that are idempotent at the carrier: ending a call twice is harmless,
and every Telnyx command carries a ``command_id`` that Telnyx de-duplicates per call
(``derive_key``-derived, so a retried webhook or a second replica produces the same id).
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from urllib.parse import quote

import httpx

from relay.config.settings import TelnyxSettings, TwilioSettings
from relay.domain.errors import ConfigurationError, ProviderError, ProviderTimeout, RateLimited
from relay.domain.ids import derive_key
from relay.domain.jsontypes import JsonObject, JsonValue

DEFAULT_TIMEOUT = httpx.Timeout(connect=3.0, read=10.0, write=5.0, pool=3.0)
"""Telnyx documents ``answer`` with ``stream_url`` as potentially synchronous (it waits for
the stream to be set up), hence a read timeout well above the usual sub-second response."""

_RETRY_DELAY_S = 0.25
_TWILIO_CALL_NOT_IN_PROGRESS = 21220
_TELNYX_CALL_ALREADY_ENDED = "90018"

type ClientFactory = Callable[[], httpx.AsyncClient]


@dataclass(frozen=True, slots=True)
class _Outcome:
    status: int
    body: JsonObject


async def _request(
    provider: str,
    client: httpx.AsyncClient | None,
    send: Callable[[httpx.AsyncClient], Awaitable[httpx.Response]],
    *,
    attempts: int,
    accept: Callable[[_Outcome], bool],
) -> _Outcome:
    """Send with bounded retries on transient failures; ``accept`` decides which non-2xx
    outcomes count as success (e.g. "call already ended" for a hangup)."""
    last: ProviderError | None = None
    for attempt in range(attempts):
        if attempt:
            await asyncio.sleep(_RETRY_DELAY_S * attempt)
        try:
            if client is not None:
                response = await send(client)
            else:
                async with httpx.AsyncClient(timeout=DEFAULT_TIMEOUT) as owned:
                    response = await send(owned)
        except httpx.ConnectTimeout as exc:
            last = ProviderTimeout(provider, f"connect timeout: {exc}", ambiguous=False)
            continue
        except httpx.TimeoutException as exc:
            last = ProviderTimeout(provider, f"timeout: {exc}", ambiguous=True)
            continue
        except httpx.ConnectError as exc:
            last = ProviderError(provider, f"connection failed: {exc}", retryable=True)
            continue
        except httpx.TransportError as exc:
            last = ProviderError(
                provider, f"transport error: {exc}", retryable=True, ambiguous=True
            )
            continue
        outcome = _Outcome(response.status_code, _json_body(response))
        if 200 <= response.status_code < 300 or accept(outcome):
            return outcome
        error = _status_error(provider, response, outcome.body)
        if not error.retryable:
            raise error
        last = error
    assert last is not None
    raise last


def _json_body(response: httpx.Response) -> JsonObject:
    try:
        value = response.json()
    except ValueError:
        return {}
    return value if isinstance(value, dict) else {}


def _status_error(provider: str, response: httpx.Response, body: JsonObject) -> ProviderError:
    status = response.status_code
    code = _provider_code(body)
    if status == 429:
        retry_after = response.headers.get("retry-after")
        try:
            delay = float(retry_after) if retry_after is not None else None
        except ValueError:
            delay = None
        return RateLimited(provider, "rate limited", retry_after_s=delay)
    message = f"HTTP {status}" + (f" (code {code})" if code else "")
    return ProviderError(
        provider,
        message,
        status=status,
        retryable=status >= 500,
        ambiguous=status >= 500,
        provider_code=code,
    )


def _provider_code(body: JsonObject) -> str | None:
    code = body.get("code")  # Twilio: {"code": 21220, "message": ..., "status": 400}
    if isinstance(code, int | str) and not isinstance(code, bool):
        return str(code)
    errors = body.get("errors")  # Telnyx: {"errors": [{"code": "90018", "title": ...}]}
    if isinstance(errors, list):
        for item in errors:
            if isinstance(item, dict) and isinstance(item.get("code"), str | int):
                return str(item["code"])
    return None


def _telnyx_error_codes(body: JsonObject) -> set[str]:
    errors = body.get("errors")
    if not isinstance(errors, list):
        return set()
    return {
        str(item["code"])
        for item in errors
        if isinstance(item, dict) and isinstance(item.get("code"), str | int)
    }


# --- Twilio ----------------------------------------------------------------------------------


class TwilioCallsApi:
    """``POST /2010-04-01/Accounts/{AccountSid}/Calls/{CallSid}.json`` with
    ``Status=completed`` (Update a Call resource)."""

    provider = "twilio"

    def __init__(self, settings: TwilioSettings, *, client: httpx.AsyncClient | None = None):
        self._settings = settings
        self._client = client

    def _credentials(self) -> tuple[str, str]:
        problems = []
        if not self._settings.account_sid:
            problems.append("RELAY_TWILIO__ACCOUNT_SID is not set")
        if self._settings.auth_token is None:
            problems.append("RELAY_TWILIO__AUTH_TOKEN is not set")
        if problems:
            raise ConfigurationError("twilio.call_control", problems)
        assert self._settings.account_sid is not None
        assert self._settings.auth_token is not None
        return self._settings.account_sid, self._settings.auth_token.get_secret_value()

    async def end_call(self, call_sid: str) -> None:
        account_sid, token = self._credentials()
        url = (
            f"{self._settings.api_base_url.rstrip('/')}/2010-04-01/Accounts/"
            f"{quote(account_sid, safe='')}/Calls/{quote(call_sid, safe='')}.json"
        )

        def already_ended(outcome: _Outcome) -> bool:
            # 21220 "Invalid call state": the call is no longer in progress.
            return outcome.body.get("code") == _TWILIO_CALL_NOT_IN_PROGRESS

        await _request(
            self.provider,
            self._client,
            lambda c: c.post(
                url,
                data={"Status": "completed"},
                auth=(account_sid, token),
                timeout=DEFAULT_TIMEOUT,
            ),
            attempts=2,
            accept=already_ended,
        )


# --- Telnyx ----------------------------------------------------------------------------------

TELNYX_STREAM_CODEC = "PCMU"


class TelnyxCallControlApi:
    """Telnyx Call Control commands (``POST /v2/calls/{call_control_id}/actions/...``)."""

    provider = "telnyx"

    def __init__(self, settings: TelnyxSettings, *, client: httpx.AsyncClient | None = None):
        self._settings = settings
        self._client = client

    def _api_key(self) -> str:
        if self._settings.api_key is None:
            raise ConfigurationError("telnyx.call_control", ["RELAY_TELNYX__API_KEY is not set"])
        return self._settings.api_key.get_secret_value()

    async def _command(
        self,
        call_control_id: str,
        action: str,
        body: JsonObject,
        *,
        accept: Callable[[_Outcome], bool] = lambda _: False,
    ) -> _Outcome:
        key = self._api_key()
        url = (
            f"{self._settings.api_base_url.rstrip('/')}/v2/calls/"
            f"{quote(call_control_id, safe=':')}/actions/{action}"
        )
        headers = {"Authorization": f"Bearer {key}", "Accept": "application/json"}
        return await _request(
            self.provider,
            self._client,
            lambda c: c.post(url, json=body, headers=headers, timeout=DEFAULT_TIMEOUT),
            attempts=2,
            accept=accept,
        )

    async def answer_with_stream(self, call_control_id: str, stream_url: str) -> None:
        """Answer and start a bidirectional RTP media stream to ``stream_url``.

        ``enable_reconnect`` is false by design: a reconnect would resume media into a
        session whose carrier buffer state is unknown, so a drop ends the call's media and
        the host continues by SMS. ``stream_codec`` pins the inbound stream to PCMU too
        (otherwise Telnyx streams the call's negotiated codec).
        """
        await self._command(call_control_id, "answer", answer_body(call_control_id, stream_url))

    async def answer_plain(self, call_control_id: str) -> None:
        """Answer without media streaming (to speak a rejection message)."""
        body: JsonObject = {"command_id": derive_key("telnyx.answer", call_control_id)}
        await self._command(call_control_id, "answer", body)

    async def speak(
        self, call_control_id: str, text: str, *, voice: str, client_state: str
    ) -> None:
        body: JsonObject = {
            "payload": text,
            "voice": voice,
            "client_state": client_state,
            "command_id": derive_key("telnyx.speak", call_control_id, client_state),
        }
        await self._command(call_control_id, "speak", body)

    async def reject(self, call_control_id: str, cause: str = "CALL_REJECTED") -> None:
        body: JsonObject = {
            "cause": cause,
            "command_id": derive_key("telnyx.reject", call_control_id),
        }
        await self._command(call_control_id, "reject", body)

    async def hangup(self, call_control_id: str) -> None:
        body: JsonObject = {"command_id": derive_key("telnyx.hangup", call_control_id)}

        def already_ended(outcome: _Outcome) -> bool:
            return _TELNYX_CALL_ALREADY_ENDED in _telnyx_error_codes(outcome.body)

        await self._command(call_control_id, "hangup", body, accept=already_ended)


def answer_body(call_control_id: str, stream_url: str) -> JsonObject:
    body: dict[str, JsonValue] = {
        "stream_url": stream_url,
        "stream_track": "inbound_track",
        "stream_codec": TELNYX_STREAM_CODEC,
        "stream_bidirectional_mode": "rtp",
        "stream_bidirectional_codec": TELNYX_STREAM_CODEC,
        "enable_reconnect": False,
        "command_id": derive_key("telnyx.answer", call_control_id),
    }
    return body
