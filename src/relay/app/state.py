"""Per-application state and the FastAPI dependencies built on it (authentication, roles).

Routers are created when the application object is built, but the components they use
(database pool, Temporal client, call host) only exist once the lifespan has started. Route
handlers therefore reach components through ``AppState`` at request time; before startup
completes (or after shutdown began) they answer 503 rather than touch a half-built runtime.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from typing import Annotated, Any

import httpx
from fastapi import Depends, Request, Security
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from relay.app.auth import ANY_ROLE, CAPABILITY, OidcVerifier, Principal, bearer_token
from relay.app.sse import ChangeHub
from relay.app.wiring import Overrides, Runtime
from relay.config.capabilities import CapabilityStatus, evaluate_capabilities
from relay.config.settings import Settings
from relay.conversations.voice_host import VoiceCallHost
from relay.domain.enums import Role
from relay.domain.errors import CapabilityUnavailable, NotFound
from relay.integrations.delivery.coverage import CoverageCheck
from relay.storage.db import Connection, Database, DatabaseOptions

log = logging.getLogger(__name__)

_LOCAL_ENVIRONMENTS = frozenset({"development", "dev", "local", "test"})


class AppState:
    def __init__(
        self,
        settings: Settings,
        *,
        overrides: Overrides | None = None,
        oidc_http: httpx.AsyncClient | None = None,
    ) -> None:
        self.settings = settings
        self.capabilities: dict[str, CapabilityStatus] = evaluate_capabilities(settings)
        self.coverage = CoverageCheck(self.capabilities)
        self.overrides = overrides or Overrides()
        self.hub = ChangeHub()
        self.runtime: Runtime | None = None
        self.call_host: VoiceCallHost | None = None
        self.draining = False
        self._owns_http = oidc_http is None
        self.oidc_http = oidc_http or httpx.AsyncClient(follow_redirects=False)
        self.verifier: OidcVerifier | None = None
        if self.capabilities[CAPABILITY].available:
            self.verifier = OidcVerifier(
                settings.oidc,
                http=self.oidc_http,
                require_portfolio_scope=settings.oidc.require_portfolio_scope,
                # Deployed environments are labelled e.g. staging or prod (Terraform); a
                # loopback issuer over plain http only makes sense on a developer machine.
                allow_loopback_http=settings.environment in _LOCAL_ENVIRONMENTS,
            )
        self.database = DeferredDatabase()
        self._slugs: dict[uuid.UUID, str] = {}

    async def drain(self, timeout_s: float | None = None) -> int:
        """Stop admitting calls and wait for active calls to end (at most ``timeout_s``,
        default ``RELAY_HTTP__DRAIN_TIMEOUT_S``). Returns the number still active."""
        self.draining = True
        host = self.call_host
        if host is None:
            return 0
        limit = self.settings.http.drain_timeout_s if timeout_s is None else timeout_s
        loop = asyncio.get_running_loop()
        deadline = loop.time() + limit
        # The call host exposes a count, not a completion signal; polling a few times a
        # second during shutdown costs nothing.
        while host.active_calls and loop.time() < deadline:  # noqa: ASYNC110
            await asyncio.sleep(min(0.25, max(0.0, deadline - loop.time())))
        if host.active_calls:
            log.warning("drain timeout reached", extra={"calls": host.active_calls})
        return host.active_calls

    def rt(self) -> Runtime:
        if self.runtime is None:
            raise CapabilityUnavailable("api", "the service is starting or shutting down")
        return self.runtime

    async def aclose_http(self) -> None:
        if self._owns_http:
            await self.oidc_http.aclose()

    async def portfolio_slug(self, portfolio_id: uuid.UUID) -> str:
        slug = self._slugs.get(portfolio_id)
        if slug is None:
            async with self.rt().db.acquire() as conn:
                slug = await conn.fetchval(
                    "SELECT slug FROM portfolios WHERE id = $1", portfolio_id
                )
            if slug is None:
                raise NotFound(f"portfolio {portfolio_id} does not exist")
            self._slugs[portfolio_id] = slug
        return slug


class DeferredDatabase(Database):
    """A ``Database`` handle that can be given to routers at build time and is bound to the
    real pool when the lifespan starts. Using it before binding raises
    ``CapabilityUnavailable`` (the webhook routes turn that into a 503)."""

    def __init__(self) -> None:  # deliberately does not create a pool
        self._target: Database | None = None
        self._options = DatabaseOptions()

    def bind(self, target: Database | None) -> None:
        self._target = target

    def _require(self) -> Database:
        if self._target is None:
            raise CapabilityUnavailable("database", "the service is starting or shutting down")
        return self._target

    async def close(self) -> None:
        self._target = None

    def acquire(self) -> AbstractAsyncContextManager[Connection]:  # type: ignore[override]
        return self._require().acquire()

    def transaction(  # type: ignore[override]
        self, *, isolation: Any = "read_committed", readonly: bool = False
    ) -> AbstractAsyncContextManager[Connection]:
        return self._require().transaction(isolation=isolation, readonly=readonly)


def app_state(request: Request) -> AppState:
    state: AppState = request.app.state.relay
    return state


_bearer = HTTPBearer(auto_error=False, description="OIDC access token from the configured issuer")


def require(*roles: Role, action: str = "this operation") -> Callable[..., Awaitable[Principal]]:
    """Dependency: a verified principal holding one of ``roles`` (any Relay role if none)."""
    allowed = roles or ANY_ROLE

    async def dependency(
        request: Request,
        credentials: Annotated[HTTPAuthorizationCredentials | None, Security(_bearer)],
    ) -> Principal:
        state = app_state(request)
        if state.verifier is None:
            status = state.capabilities[CAPABILITY]
            raise CapabilityUnavailable(CAPABILITY, "missing " + ", ".join(status.missing))
        header = f"Bearer {credentials.credentials}" if credentials is not None else None
        principal = await state.verifier.verify(bearer_token(header))
        principal.require_any(allowed, action)
        return principal

    return dependency


StateDep = Annotated[AppState, Depends(app_state)]
