"""Carrier HTTP and WebSocket routes: admit calls, verify every request, hand transports to the
``CallHandler``.

The composition package mounts the routers returned here. Every route verifies the carrier's
signature against the *configured public URL* (never proxy-rewritten request headers) before
acting; without the configuration needed to verify and to act, routes answer with an explicit
unavailable response -- never a simulated success:

* Twilio voice webhook: TwiML ``<Say>`` + ``<Hangup/>`` (HTTP 200, so Twilio plays it).
* Telnyx webhook: HTTP 503 naming the missing settings.
* Media WebSockets: the handshake is refused with close code 1011.

A failed signature is refused with HTTP 403 (webhooks) or close code 1008 before the WebSocket
is accepted (an ASGI server turns a pre-accept close into an HTTP 403 handshake response), and
counted in ``relay.webhook.rejected``. A Twilio media stream whose ``start`` frame does not
match the call its per-call Stream URL was issued for (``TwilioStreamBinding``) is closed with
1008 as well, and counted the same way; no carrier command is ever sent for such a stream.
"""

from __future__ import annotations

import logging
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Sequence
from urllib.parse import parse_qsl

import httpx
from fastapi import APIRouter, BackgroundTasks, Request, Response, WebSocket
from fastapi.responses import JSONResponse

from relay.config.settings import Settings
from relay.domain.errors import InvalidInput, SignatureInvalid
from relay.integrations.signatures import TwilioSigningSecrets, verify_telnyx, verify_twilio
from relay.observability import names
from relay.observability.instruments import counter
from relay.realtime.contracts import CallHandler, CallStatusSink, CarrierCallEnded, IncomingCall
from relay.realtime.protocols import MediaTransport
from relay.realtime.transports._wire import (
    CLOSE_INTERNAL_ERROR,
    CLOSE_POLICY_VIOLATION,
    CLOSE_PROTOCOL_ERROR,
    CLOSE_UNSUPPORTED_DATA,
    StarletteWebSocket,
    parse_message,
)
from relay.realtime.transports.admission import (
    DEFAULT_UNAVAILABLE_MESSAGE,
    TELNYX_REJECT_STATE,
    TELNYX_STREAM_PATH,
    TWILIO_STREAM_PATH,
    TWILIO_STREAM_TTL_S,
    TelnyxAdmission,
    TwilioStreamBinding,
    admit_within,
    twiml_connect_stream,
    twiml_say_hangup,
    wss_url,
)
from relay.realtime.transports.errors import (
    MediaStreamError,
    StreamBindingInvalid,
    UnsupportedMediaFormat,
)
from relay.realtime.transports.rest import TelnyxCallControlApi, TwilioCallsApi
from relay.realtime.transports.telnyx import TelnyxMediaTransport
from relay.realtime.transports.twilio import TwilioMediaTransport

log = logging.getLogger(__name__)

TWILIO_INBOUND_PATH = "/voice/twilio/inbound"
TWILIO_STATUS_PATH = "/voice/twilio/status"
TWILIO_FINAL_STATUSES = frozenset({"completed", "busy", "failed", "no-answer", "canceled"})
"""Twilio ``CallStatus`` values after which the call will not progress further."""
TELNYX_WEBHOOK_PATH = "/voice/telnyx/webhook"
HANDSHAKE_TIMEOUT_S = 10.0


def _rejected(provider: str, channel: str) -> None:
    counter(names.M_WEBHOOK_REJECTED).add(
        1, {names.ATTR_PROVIDER: provider, names.ATTR_CHANNEL: channel}
    )


def _raw_query(scope_query: object) -> str:
    return scope_query.decode("latin-1") if isinstance(scope_query, bytes) else ""


def _with_query(url: str, query: str) -> str:
    return f"{url}?{query}" if query else url


def _twiml(document: str) -> Response:
    return Response(content=document, media_type="text/xml")


def _unavailable(capability: str, problems: Sequence[str]) -> JSONResponse:
    return JSONResponse(
        {"error": "capability_unavailable", "capability": capability, "missing": list(problems)},
        status_code=503,
    )


async def _host_call(
    handler: CallHandler, transport: MediaTransport, carrier: str, call_id: str
) -> None:
    """Run the call; whatever happens, the transport is closed when this returns."""
    try:
        await handler.run_call(transport)
    except Exception:
        log.exception("%s call %s: call handler failed", carrier, call_id)
    finally:
        await transport.close()


# --- Twilio ----------------------------------------------------------------------------------


def twilio_voice_router(
    handler: CallHandler,
    settings: Settings,
    *,
    http_client: httpx.AsyncClient | None = None,
    admit_timeout_s: float | None = None,
    handshake_timeout_s: float = HANDSHAKE_TIMEOUT_S,
    status_sink: CallStatusSink | None = None,
    clock: Callable[[], float] = time.time,
    stream_ttl_s: float = TWILIO_STREAM_TTL_S,
) -> APIRouter:
    """``POST /voice/twilio/inbound`` (voice webhook -> TwiML),
    ``WS /voice/twilio/stream/{binding}`` (Media Streams, one URL per admitted call) and
    ``POST /voice/twilio/status`` (the number's voice status callback, configured in Twilio
    with at least the ``completed`` event; final statuses go to ``status_sink``).
    ``http_client`` is used for the REST hangup (one per call if omitted); ``admit_timeout_s``
    defaults to ``RELAY_VOICE__ADMIT_TIMEOUT_S``. ``clock`` (wall clock) and ``stream_ttl_s``
    govern how long an issued Stream URL can open a stream."""
    if admit_timeout_s is None:
        admit_timeout_s = settings.voice.admit_timeout_s
    router = APIRouter()
    twilio = settings.twilio
    public = settings.http.public_base_url
    calls_api = TwilioCallsApi(twilio, client=http_client)

    def problems() -> list[str]:
        missing = []
        if not public:
            missing.append("RELAY_HTTP__PUBLIC_BASE_URL")
        if twilio.auth_token is None or not twilio.auth_token.get_secret_value():
            missing.append("RELAY_TWILIO__AUTH_TOKEN")
        if not twilio.account_sid:
            missing.append("RELAY_TWILIO__ACCOUNT_SID")
        return missing

    def signing_secrets() -> TwilioSigningSecrets:
        assert twilio.auth_token is not None
        return TwilioSigningSecrets(
            twilio.auth_token.get_secret_value(),
            {key: value.get_secret_value() for key, value in twilio.shared_signing_keys.items()},
        )

    # One instance per router: it remembers which bindings already opened a stream here.
    binding = (
        TwilioStreamBinding(twilio.auth_token.get_secret_value(), ttl_s=stream_ttl_s, clock=clock)
        if twilio.auth_token is not None and twilio.auth_token.get_secret_value()
        else None
    )

    async def verified_form(request: Request, path: str) -> dict[str, list[str]] | None:
        """The request's form fields, or ``None`` when the signature does not verify."""
        assert public is not None
        form = await request.form()
        params: dict[str, list[str]] = {}
        for key, value in form.multi_items():
            if isinstance(value, str):
                params.setdefault(key, []).append(value)
        url = _with_query(public + path, _raw_query(request.scope.get("query_string")))
        try:
            verify_twilio(
                signing_secrets(),
                url=url,
                signature=request.headers.get("x-twilio-signature"),
                params=params,
                settings_header=request.headers.get("x-twilio-webhooks-signature-settings"),
            )
        except SignatureInvalid as exc:
            _rejected("twilio", "voice_webhook")
            log.warning("twilio voice webhook rejected (%s): %s", path, exc)
            return None
        return params

    @router.post(TWILIO_INBOUND_PATH)
    async def twilio_inbound(request: Request) -> Response:
        missing = problems()
        if missing:
            log.error("twilio voice webhook unavailable; missing %s", ", ".join(missing))
            return _twiml(twiml_say_hangup(DEFAULT_UNAVAILABLE_MESSAGE))
        assert public is not None
        params = await verified_form(request, TWILIO_INBOUND_PATH)
        if params is None:
            return Response(status_code=403)

        def first(name: str) -> str:
            values = params.get(name) or [""]
            return values[0]

        call_sid = first("CallSid")
        if not call_sid:
            return Response("missing CallSid", status_code=400, media_type="text/plain")
        incoming = IncomingCall("twilio", call_sid, first("From"), first("To"))
        admission = await admit_within(handler, incoming, timeout_s=admit_timeout_s)
        if not admission.accepted:
            return _twiml(twiml_say_hangup(admission.reject_message))
        assert binding is not None
        try:
            path = f"{TWILIO_STREAM_PATH}/{binding.issue(call_sid, admission.stream_parameters)}"
            document = twiml_connect_stream(wss_url(public, path), admission.stream_parameters)
        except InvalidInput:
            log.exception("twilio call %s: admission produced unusable stream parameters", call_sid)
            document = twiml_say_hangup(DEFAULT_UNAVAILABLE_MESSAGE)
        return _twiml(document)

    @router.post(TWILIO_STATUS_PATH)
    async def twilio_status(request: Request) -> Response:
        missing = problems()
        if missing:
            log.error("twilio status callback unavailable; missing %s", ", ".join(missing))
            return _unavailable("twilio.voice", missing)
        params = await verified_form(request, TWILIO_STATUS_PATH)
        if params is None:
            return Response(status_code=403)
        call_sid = (params.get("CallSid") or [""])[0]
        status = (params.get("CallStatus") or [""])[0]
        if not call_sid:
            return Response("missing CallSid", status_code=400, media_type="text/plain")
        if status not in TWILIO_FINAL_STATUSES or status_sink is None:
            return Response(status_code=204)
        try:
            await status_sink.on_call_ended(CarrierCallEnded("twilio", call_sid, status))
        except Exception:
            log.exception("twilio call %s: recording the final call status failed", call_sid)
            return Response(status_code=503)
        return Response(status_code=204)

    @router.websocket(TWILIO_STREAM_PATH + "/{stream_binding}")
    async def twilio_stream(websocket: WebSocket, stream_binding: str) -> None:
        missing = problems()
        if missing:
            log.error("twilio media stream unavailable; missing %s", ", ".join(missing))
            await websocket.close(code=CLOSE_INTERNAL_ERROR)
            return
        assert public is not None
        assert binding is not None
        try:
            # Also restricts the segment to URL-safe characters, so the URL rebuilt below is
            # byte-for-byte the one Relay issued (and Twilio signed).
            binding.check_fresh(stream_binding)
        except StreamBindingInvalid as exc:
            _rejected("twilio", "media_stream")
            log.warning("twilio media stream handshake rejected: %s", exc)
            await websocket.close(code=CLOSE_POLICY_VIOLATION)
            return
        path = f"{TWILIO_STREAM_PATH}/{stream_binding}"
        query = _raw_query(websocket.scope.get("query_string"))
        signature = websocket.headers.get("x-twilio-signature")
        settings_header = websocket.headers.get("x-twilio-webhooks-signature-settings")
        # The Stream URL in our TwiML is wss://; whether Twilio signs it with that scheme or
        # the https equivalent is not stated in its docs, so both are accepted (same secret,
        # same host and path). verify_twilio adds the trailing-slash and port variants.
        candidates = [
            _with_query(wss_url(public, path), query),
            _with_query(public + path, query),
        ]
        try:
            _verify_twilio_any(signing_secrets(), candidates, signature, settings_header)
        except SignatureInvalid as exc:
            _rejected("twilio", "media_stream")
            log.warning("twilio media stream handshake rejected: %s", exc)
            await websocket.close(code=CLOSE_POLICY_VIOLATION)
            return
        await websocket.accept()
        ws = StarletteWebSocket(websocket)
        try:
            transport = await TwilioMediaTransport.accept(
                ws,
                end_call=calls_api.end_call,
                handshake_timeout_s=handshake_timeout_s,
                authorize=lambda call: binding.verify(
                    stream_binding, call.call_id, call.parameters
                ),
            )
        except StreamBindingInvalid as exc:
            # The start frame names a call (or parameters) this URL was not issued for, or the
            # URL was replayed. Close the socket only: ending "its" call through the REST API
            # would let anyone holding one handshake signature hang up arbitrary calls.
            _rejected("twilio", "media_stream")
            log.warning("twilio media stream refused: %s", exc)
            await ws.close(CLOSE_POLICY_VIOLATION, exc.code)
            return
        except MediaStreamError as exc:
            log.warning("twilio media stream refused: %s", exc)
            code = (
                CLOSE_UNSUPPORTED_DATA
                if isinstance(exc, UnsupportedMediaFormat)
                else CLOSE_PROTOCOL_ERROR
            )
            await ws.close(code, exc.code)
            return
        await _host_call(handler, transport, "twilio", transport.call.call_id)

    return router


def _verify_twilio_any(
    secrets: TwilioSigningSecrets,
    urls: Sequence[str],
    signature: str | None,
    settings_header: str | None,
) -> None:
    last: SignatureInvalid | None = None
    for url in urls:
        try:
            verify_twilio(
                secrets,
                url=url,
                signature=signature,
                settings_header=settings_header,
                websocket=True,
            )
        except SignatureInvalid as exc:
            last = exc
            continue
        return
    assert last is not None
    raise last


# --- Telnyx ----------------------------------------------------------------------------------


class RecentIds:
    """Bounded memory of recently seen webhook event ids (per process).

    This only absorbs fast duplicate deliveries to one replica; correctness across replicas
    and restarts comes from the derived ``command_id`` on every Call Control command.
    """

    def __init__(self, capacity: int = 4096) -> None:
        self._capacity = capacity
        self._ids: OrderedDict[str, None] = OrderedDict()

    def first_time(self, event_id: str) -> bool:
        if event_id in self._ids:
            self._ids.move_to_end(event_id)
            return False
        self._ids[event_id] = None
        if len(self._ids) > self._capacity:
            self._ids.popitem(last=False)
        return True


def telnyx_voice_router(
    handler: CallHandler,
    settings: Settings,
    *,
    http_client: httpx.AsyncClient | None = None,
    clock: Callable[[], float] = time.time,
    admit_timeout_s: float | None = None,
    handshake_timeout_s: float = HANDSHAKE_TIMEOUT_S,
    voice: str | None = None,
    status_sink: CallStatusSink | None = None,
) -> APIRouter:
    """``POST /voice/telnyx/webhook`` (Call Control events) and ``WS /voice/telnyx/stream``.

    Webhooks are acknowledged as soon as they are verified; admission and the resulting
    commands run as background tasks of the request (Telnyx asks for prompt acknowledgement,
    and ``answer`` with a stream URL can be slow). ``clock`` is the wall clock used for the
    signature freshness check. ``admit_timeout_s`` and ``voice`` default to
    ``RELAY_VOICE__ADMIT_TIMEOUT_S`` and ``RELAY_TELNYX__SPEAK_VOICE``. ``call.hangup`` events
    go to ``status_sink``.
    """
    admit_s = admit_timeout_s if admit_timeout_s is not None else settings.voice.admit_timeout_s
    speak_voice = voice if voice is not None else settings.telnyx.speak_voice
    router = APIRouter()
    telnyx = settings.telnyx
    public = settings.http.public_base_url
    api = TelnyxCallControlApi(telnyx, client=http_client)
    seen = RecentIds()

    def action_problems() -> list[str]:
        missing = []
        if not public:
            missing.append("RELAY_HTTP__PUBLIC_BASE_URL")
        if telnyx.api_key is None:
            missing.append("RELAY_TELNYX__API_KEY")
        return missing

    def admission() -> TelnyxAdmission:
        assert public is not None
        return TelnyxAdmission(handler, api, public, admit_timeout_s=admit_s, voice=speak_voice)

    @router.post(TELNYX_WEBHOOK_PATH)
    async def telnyx_webhook(request: Request, background: BackgroundTasks) -> Response:
        if not telnyx.public_key:
            log.error("telnyx webhook unavailable; RELAY_TELNYX__PUBLIC_KEY is not set")
            return _unavailable("telnyx.voice", ["RELAY_TELNYX__PUBLIC_KEY"])
        body = await request.body()
        try:
            verify_telnyx(
                telnyx.public_key,
                signature_b64=request.headers.get("telnyx-signature-ed25519"),
                timestamp=request.headers.get("telnyx-timestamp"),
                payload=body,
                now=clock(),
            )
        except SignatureInvalid as exc:
            _rejected("telnyx", "voice_webhook")
            log.warning("telnyx webhook rejected: %s", exc)
            return JSONResponse({"error": "signature_invalid"}, status_code=403)
        envelope = parse_message(body.decode("utf-8", errors="replace"))
        data = envelope.get("data") if envelope is not None else None
        if not isinstance(data, dict):
            return JSONResponse({"error": "malformed_event"}, status_code=400)
        event_type = data.get("event_type")
        event_id = data.get("id")
        payload = data.get("payload")
        payload = payload if isinstance(payload, dict) else {}
        call_control_id = payload.get("call_control_id")

        if event_type == "call.initiated" and payload.get("direction") == "incoming":
            missing = action_problems()
            if missing:
                log.error("telnyx call admission unavailable; missing %s", ", ".join(missing))
                return _unavailable("telnyx.voice", missing)
            if not isinstance(call_control_id, str) or not call_control_id:
                return JSONResponse({"error": "missing call_control_id"}, status_code=400)
            if isinstance(event_id, str) and not seen.first_time(event_id):
                return JSONResponse({"status": "duplicate"})
            from_number, to_number = payload.get("from"), payload.get("to")
            background.add_task(
                _guarded,
                admission().on_call_initiated,
                call_control_id,
                from_number if isinstance(from_number, str) else "",
                to_number if isinstance(to_number, str) else "",
            )
            return JSONResponse({"status": "accepted"})

        if (
            event_type == "call.speak.ended"
            and isinstance(call_control_id, str)
            and payload.get("client_state") == TELNYX_REJECT_STATE
        ):
            # Only the rejection message Relay itself spoke ends in a hangup.
            missing = action_problems()
            if missing:
                return _unavailable("telnyx.voice", missing)
            if isinstance(event_id, str) and not seen.first_time(event_id):
                return JSONResponse({"status": "duplicate"})
            background.add_task(
                _guarded, admission().on_speak_ended, call_control_id, TELNYX_REJECT_STATE
            )
            return JSONResponse({"status": "accepted"})

        if (
            event_type == "call.hangup"
            and status_sink is not None
            and isinstance(call_control_id, str)
            and call_control_id
        ):
            if isinstance(event_id, str) and not seen.first_time(event_id):
                return JSONResponse({"status": "duplicate"})
            cause = payload.get("hangup_cause")
            background.add_task(
                _guarded,
                status_sink.on_call_ended,
                CarrierCallEnded(
                    "telnyx", call_control_id, cause if isinstance(cause, str) else "hangup"
                ),
            )
            return JSONResponse({"status": "accepted"})

        return JSONResponse({"status": "ignored"})

    @router.websocket(TELNYX_STREAM_PATH)
    async def telnyx_stream(websocket: WebSocket) -> None:
        missing = action_problems() + ([] if telnyx.public_key else ["RELAY_TELNYX__PUBLIC_KEY"])
        if missing:
            log.error("telnyx media stream unavailable; missing %s", ", ".join(missing))
            await websocket.close(code=CLOSE_INTERNAL_ERROR)
            return
        assert public is not None
        assert telnyx.public_key is not None
        query = _raw_query(websocket.scope.get("query_string"))
        # Telnyx signs "{timestamp}|{stream_url}" with the URL exactly as given in the answer
        # command, query string included -- which is how the stream parameters are trusted.
        stream_url = _with_query(wss_url(public, TELNYX_STREAM_PATH), query)
        try:
            verify_telnyx(
                telnyx.public_key,
                signature_b64=websocket.headers.get("telnyx-signature-ed25519"),
                timestamp=websocket.headers.get("telnyx-timestamp"),
                payload=stream_url.encode(),
                now=clock(),
            )
            parameters = _unique_query(query)
        except SignatureInvalid as exc:
            _rejected("telnyx", "media_stream")
            log.warning("telnyx media stream handshake rejected: %s", exc)
            await websocket.close(code=CLOSE_POLICY_VIOLATION)
            return
        await websocket.accept()
        ws = StarletteWebSocket(websocket)
        try:
            transport = await TelnyxMediaTransport.accept(
                ws,
                parameters=parameters,
                end_call=api.hangup,
                handshake_timeout_s=handshake_timeout_s,
            )
        except MediaStreamError as exc:
            log.warning("telnyx media stream refused: %s", exc)
            code = (
                CLOSE_UNSUPPORTED_DATA
                if isinstance(exc, UnsupportedMediaFormat)
                else CLOSE_PROTOCOL_ERROR
            )
            await ws.close(code, exc.code)
            return
        await _host_call(handler, transport, "telnyx", transport.call.call_id)

    return router


def _unique_query(query: str) -> dict[str, str]:
    pairs = parse_qsl(query, keep_blank_values=True)
    parameters = dict(pairs)
    if len(parameters) != len(pairs):
        raise SignatureInvalid("stream URL repeats a parameter")
    return parameters


async def _guarded[*Ts](command: Callable[[*Ts], Awaitable[None]], *args: *Ts) -> None:
    """Background webhook work: failures are logged (the webhook was already acknowledged)."""
    try:
        await command(*args)
    except Exception:
        log.exception("telnyx webhook follow-up failed")
