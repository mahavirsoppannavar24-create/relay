"""The API process: ``create_app(settings)`` and ``serve(settings)``.

Mounted surfaces:

* carrier voice routes (Twilio webhook + Media Streams, Telnyx Call Control + media) whose
  ``CallHandler`` is the ``VoiceCallHost``;
* messaging webhooks (Twilio SMS + status callbacks, SendGrid Inbound Parse);
* the operator API under ``/v1`` (OIDC bearer) and its event stream ``/v1/stream``;
* the operator console at ``/console`` plus ``/console/config.json`` (public OIDC values
  the console needs to sign in -- never secrets);
* ``/healthz`` (process is up) and ``/readyz`` (database and Temporal reachable, not
  draining; also reports ``delivery: degraded`` when an active policy routes on-call
  contacts to a channel with no configured provider, without leaving rotation).

Every HTTP request body is size-limited before any handler, signature check or bearer
validation reads it (``relay.app.limits``; 413 ``payload_too_large``).
``DEFAULT_MAX_BODY_BYTES`` covers carrier and SMS webhooks and the ``/v1`` JSON commands;
policy publishing and SendGrid Inbound Parse (e-mails with attachments, up to 30 MB at the
provider) have their own limits in ``BODY_LIMITS``. The request line and headers are bounded
by the HTTP parser (``MAX_HEADER_BYTES``).

Shutdown drains calls *before* the HTTP server closes connections: uvicorn tells every open
connection (media WebSockets included) to close before it runs the lifespan shutdown, so a
drain implemented only in the lifespan would cut live calls. ``serve`` therefore uses a
server whose shutdown first stops admission and waits up to ``RELAY_HTTP__DRAIN_TIMEOUT_S``
for active calls; the lifespan repeats the (idempotent) drain for other ASGI servers.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import re
import socket
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Annotated, Any

import uvicorn
from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from starlette.types import ASGIApp, Message, Receive, Scope, Send

import relay
from relay.app.auth import Principal
from relay.app.errors import install_error_handlers, relay_error_response
from relay.app.limits import BodyLimit, RouteLimit
from relay.app.operator import MAX_POLICY_BYTES, operator_router
from relay.app.sse import ChangeListener, event_stream, policy_invalidation_hook
from relay.app.state import AppState, StateDep, require
from relay.app.wiring import Overrides, build_call_host, build_runtime
from relay.config.settings import Settings
from relay.conversations.voice_host import MSG_UNAVAILABLE
from relay.domain.errors import CapabilityUnavailable
from relay.integrations.delivery.routes import messaging_router
from relay.realtime.contracts import CallAdmission, CarrierCallEnded, IncomingCall
from relay.realtime.protocols import MediaTransport
from relay.realtime.transports.routes import telnyx_voice_router, twilio_voice_router

log = logging.getLogger(__name__)

READY_TIMEOUT_S = 2.0

DEFAULT_MAX_BODY_BYTES = 64 * 1024
SENDGRID_INBOUND_MAX_BODY_BYTES = 32 * 1024 * 1024
"""SendGrid accepts inbound messages up to 30 MB; the margin covers multipart framing."""
BODY_LIMITS = (
    RouteLimit("POST", re.compile(r"/v1/portfolios/[^/]+/policies"), MAX_POLICY_BYTES),
    RouteLimit("POST", re.compile(r"/webhooks/sendgrid/inbound/[^/]+"),
               SENDGRID_INBOUND_MAX_BODY_BYTES),
)  # fmt: skip
MAX_HEADER_BYTES = 16 * 1024

DESCRIPTION = """\
Operator API of Relay: maintenance requests (projections of their durable workflows),
human decisions on them, conversation transcripts, live calls and per-portfolio policy.

Authentication: an OIDC access token from the configured issuer in
`Authorization: Bearer <token>`. Roles come from the token's configured roles claim:
`viewer` (read), `operator` (cancel, reschedule, assign vendor, acknowledge emergencies),
`approver` (approvals, within the policy's limits), `on_call` (acknowledge emergencies),
`admin` (approvals, policy). The token's portfolio claim (default `relay_portfolios`: a
list of portfolio slugs, or `*` for all) limits every read, command and stream event to
those portfolios; a token without it is refused with 403 unless the deployment does not
require portfolio scope (see `operator_auth` in `/v1/capabilities`). Every command requires
an `Idempotency-Key` header and is recorded in the audit log. Request bodies are limited in
size (413).
"""

TAGS = [
    {"name": "requests", "description": "Maintenance requests and their history."},
    {"name": "commands", "description": "Human decisions applied to a request's workflow."},
    {"name": "conversations", "description": "Conversation transcripts and live calls."},
    {"name": "policy", "description": "Portfolios and versioned operational policy."},
    {"name": "system", "description": "Capabilities, health and the change stream."},
]


StreamViewer = Annotated[Principal, Depends(require(action="subscribing to changes"))]


class CallHandlerProxy:
    """The ``CallHandler`` handed to carrier routes at build time; delegates to the call
    host once the lifespan has built it and refuses calls while starting or draining."""

    def __init__(self, state: AppState) -> None:
        self._state = state

    async def admit(self, call: IncomingCall) -> CallAdmission:
        host = self._state.call_host
        if host is None or self._state.draining:
            return CallAdmission(False, reject_message=MSG_UNAVAILABLE)
        return await host.admit(call)

    async def run_call(self, transport: MediaTransport) -> None:
        host = self._state.call_host
        if host is None:
            await transport.hangup()
            return
        await host.run_call(transport)

    async def on_call_ended(self, event: CarrierCallEnded) -> None:
        host = self._state.call_host
        if host is None:
            # Not started yet or shutting down: the reaper closes the session later.
            raise CapabilityUnavailable("voice", "call host is not running")
        await host.on_call_ended(event)


class SecurityHeaders:
    """Conservative response headers. The console is same-origin vanilla JS. Its token
    requests go to the configured issuer (``connect-src``), and its silent token renewal
    loads the issuer's authorization endpoint in a hidden frame that returns to a console
    page, so the issuer may be framed by the console and console pages may be framed by
    themselves -- never by another origin."""

    def __init__(self, app: ASGIApp, *, issuer: str | None) -> None:
        self._app = app
        allowed = "'self'" + (f" {_origin(issuer)}" if issuer else "")
        self._csp = (
            "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; "
            f"connect-src {allowed}; frame-src {allowed}; frame-ancestors 'self'; "
            "base-uri 'none'; form-action 'self'; object-src 'none'"
        ).encode()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        console = str(scope.get("path", "")).startswith("/console")

        async def wrapped(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = list(message.get("headers", []))
                headers.append((b"x-content-type-options", b"nosniff"))
                headers.append((b"referrer-policy", b"no-referrer"))
                if console:
                    headers.append((b"content-security-policy", self._csp))
                    headers.append((b"x-frame-options", b"SAMEORIGIN"))
                elif not any(name.lower() == b"cache-control" for name, _ in headers):
                    headers.append((b"cache-control", b"no-store"))
                message["headers"] = headers
            await send(message)

        await self._app(scope, receive, wrapped)


def _origin(url: str) -> str:
    scheme, _, rest = url.partition("://")
    return f"{scheme}://{rest.split('/', 1)[0]}"


def create_app(
    settings: Settings,
    *,
    overrides: Overrides | None = None,
    oidc_http: Any = None,
) -> FastAPI:
    """Build the API application. No I/O happens here; the lifespan connects."""
    state = AppState(settings, overrides=overrides, oidc_http=oidc_http)

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        rt = await build_runtime(settings, role="api", overrides=state.overrides)
        state.runtime = rt
        state.database.bind(rt.db)
        state.call_host = build_call_host(rt)
        state.draining = False
        stop = asyncio.Event()
        assert settings.database.url is not None
        listener = ChangeListener(
            settings.database.url.get_secret_value(),
            state.hub,
            hooks=(policy_invalidation_hook(rt.policies.invalidate),),
        )
        app.state.listener = listener
        listener_task = asyncio.create_task(listener.run(stop), name="relay-change-listener")
        unavailable = sorted(n for n, s in state.capabilities.items() if not s.available)
        log.info("api started", extra={"outcome": "unavailable: " + ", ".join(unavailable)})
        try:
            yield
        finally:
            await state.drain()
            state.hub.close_all("shutdown")
            stop.set()
            with contextlib.suppress(Exception):
                async with asyncio.timeout(10):
                    await listener_task
            if not listener_task.done():
                listener_task.cancel()
            state.call_host = None
            state.runtime = None
            state.database.bind(None)
            await rt.aclose()
            await state.aclose_http()

    app = FastAPI(
        title="Relay operator API",
        version=relay.__version__,
        description=DESCRIPTION,
        openapi_tags=TAGS,
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
    )
    app.state.relay = state
    install_error_handlers(app)

    handler = CallHandlerProxy(state)
    carrier_http = state.overrides.carrier_http
    app.include_router(
        twilio_voice_router(handler, settings, http_client=carrier_http, status_sink=handler),
        include_in_schema=False,
    )
    app.include_router(
        telnyx_voice_router(handler, settings, http_client=carrier_http, status_sink=handler),
        include_in_schema=False,
    )
    app.include_router(messaging_router(settings, state.database), include_in_schema=False)
    app.include_router(operator_router())

    @app.get("/healthz", tags=["system"])
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz", tags=["system"])
    async def readyz(st: StateDep) -> JSONResponse:
        checks: dict[str, str] = {}
        rt = st.runtime
        if rt is None:
            return JSONResponse({"ready": False, "checks": {"api": "starting"}}, 503)
        try:
            async with asyncio.timeout(READY_TIMEOUT_S), rt.db.acquire() as conn:
                await conn.fetchval("SELECT 1")
            checks["database"] = "ok"
        except Exception as exc:
            checks["database"] = f"unreachable ({type(exc).__name__})"
        if rt.temporal is None:
            checks["temporal"] = "not configured"
        else:
            try:
                healthy = await rt.temporal.service_client.check_health(
                    timeout=timedelta(seconds=READY_TIMEOUT_S)
                )
                checks["temporal"] = "ok" if healthy else "not serving"
            except Exception as exc:
                checks["temporal"] = f"unreachable ({type(exc).__name__})"
        if st.draining:
            checks["admission"] = "draining"
        if checks["database"] == "ok":
            # Reported, never a reason to leave rotation: carrier and messaging webhooks must
            # still be answered while a provider is missing (see /v1/capabilities).
            try:
                gaps = await st.coverage.gaps(rt.db)
            except Exception as exc:
                checks["delivery"] = f"unknown ({type(exc).__name__})"
            else:
                channels = sorted({g.channel.value for g in gaps})
                checks["delivery"] = (
                    f"degraded: on-call routes without a deliverer ({', '.join(channels)})"
                    if gaps
                    else "ok"
                )
        # An unconfigured Temporal is an explicit, reported degradation (capabilities say
        # which features are off), not a reason to take the replica out of rotation.
        ready = (
            checks["database"] == "ok"
            and checks["temporal"] in ("ok", "not configured")
            and not st.draining
        )
        return JSONResponse({"ready": ready, "checks": checks}, 200 if ready else 503)

    @app.get(
        "/v1/stream",
        tags=["system"],
        response_class=StreamingResponse,
        responses={200: {"content": {"text/event-stream": {}}, "description": "SSE stream"}},
    )
    async def stream(request: Request, st: StateDep, principal: StreamViewer) -> Any:
        """Server-sent events: ``request``, ``conversation``, ``call``, ``outbox``, ``policy``
        change hints (re-read the entity), ``resync`` (re-read everything), ``heartbeat``
        every 15 s, and a final ``expired`` or ``shutdown``."""
        st.rt()
        sub = st.hub.subscribe(principal.portfolios)
        if sub is None:
            return relay_error_response(
                CapabilityUnavailable("stream", "too many subscribers on this replica")
            )

        async def body() -> AsyncIterator[str]:
            try:
                async for chunk in event_stream(sub, expires_at=principal.expires_at):
                    yield chunk
            finally:
                st.hub.unsubscribe(sub)

        return StreamingResponse(
            body(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
        )

    @app.get("/console/config.json", include_in_schema=False)
    async def console_config() -> dict[str, str | None]:
        oidc = settings.oidc
        # roles_claim lets the console gate its controls on the same claim the API reads
        # (display only; the API stays authoritative).
        return {
            "issuer": oidc.issuer,
            "client_id": oidc.console_client_id,
            "audience": oidc.audience,
            "roles_claim": oidc.roles_claim,
        }

    from relay.console import STATIC_DIR

    if STATIC_DIR.is_dir():
        app.mount("/console", StaticFiles(directory=STATIC_DIR, html=True), name="console")

    app.add_middleware(BodyLimit, default_bytes=DEFAULT_MAX_BODY_BYTES, routes=BODY_LIMITS)
    # Added last, so outermost: the headers also apply to responses BodyLimit produces.
    app.add_middleware(SecurityHeaders, issuer=settings.oidc.issuer)
    return app


class DrainingServer(uvicorn.Server):
    """uvicorn server that drains live calls before closing connections (see module doc)."""

    def __init__(self, config: uvicorn.Config, state: AppState) -> None:
        super().__init__(config)
        self._relay_state = state

    async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
        remaining = await self._relay_state.drain()
        if remaining:
            log.warning("ending calls still active after drain", extra={"calls": remaining})
        self._relay_state.hub.close_all("shutdown")
        await super().shutdown(sockets)


STARTUP_FAILED = 3
"""Exit status when the application did not start (uvicorn's own convention)."""


def serve(settings: Settings) -> int:
    """Run the API until shutdown. Returns the process exit status: non-zero when startup
    failed (for example the database was unreachable), so orchestrators restart or alert
    instead of seeing a clean exit."""
    app = create_app(settings)
    config = uvicorn.Config(
        app,
        host=settings.http.host,
        port=settings.http.port,
        lifespan="on",
        proxy_headers=False,
        server_header=False,
        log_config=None,
        ws="websockets-sansio",
        # Pinned so the header bound below holds whatever else is installed ("auto" picks
        # httptools when present, which ignores it).
        http="h11",
        h11_max_incomplete_event_size=MAX_HEADER_BYTES,
        timeout_graceful_shutdown=30,
    )
    server = DrainingServer(config, app.state.relay)
    server.run()
    return 0 if server.started else STARTUP_FAILED


__all__ = [
    "DEFAULT_MAX_BODY_BYTES",
    "SENDGRID_INBOUND_MAX_BODY_BYTES",
    "CallHandlerProxy",
    "DrainingServer",
    "create_app",
    "serve",
]
