"""OIDC bearer-token validation for the operator API.

Relay is a resource server: it never issues or stores tokens and has no local users. A
request carries an access token from the configured issuer; this module

1. reads the issuer's discovery document (``/.well-known/openid-configuration``), checks
   that it names the configured issuer exactly (OIDC Discovery 1.0, section 4.3), and takes
   ``jwks_uri`` from it;
2. fetches the JWKS and caches it for ``jwks_cache_s``; a token whose ``kid`` is not in the
   cache triggers one refresh (key rotation), rate-limited so that a stream of forged
   ``kid`` values cannot turn the API into a request amplifier against the issuer;
3. verifies signature, ``iss``, ``aud``, ``exp`` and ``nbf`` with PyJWT, accepting only the
   configured algorithms (``none`` and HMAC algorithms are refused regardless of
   configuration, because a public JWKS key must never be usable as an HMAC secret);
4. maps the roles found at the dotted ``roles_claim`` path onto ``Role`` (unknown role
   strings are ignored) and produces a ``Principal``.

Portfolio scope fails closed. The token must carry the claim at ``portfolios_claim``
(default ``relay_portfolios``; a list of portfolio slugs, a space-separated string, or
``"*"``). Every read, command and SSE event is limited to the listed portfolios; only an
explicit ``"*"`` grants all of them. A token without the claim is refused (403) rather than
treated as unrestricted: most issuers emit no such claim until someone adds a mapper, and a
missing mapper must not silently give every operator every portfolio's transcripts, spend
approvals and policy. A claim of the wrong type, or an empty list, grants nothing.

A deployment that genuinely has one operator organisation can set
``RELAY_OIDC__REQUIRE_PORTFOLIO_SCOPE=false``; tokens without the claim then see every
portfolio, and
``describe_scope`` says so wherever the deployment reports its configuration.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlsplit

import httpx
import jwt
from jwt import PyJWK

from relay.config.settings import OidcSettings
from relay.domain.enums import ActorKind, Role
from relay.domain.errors import (
    AuthenticationError,
    AuthorizationError,
    CapabilityUnavailable,
    ProviderError,
)
from relay.domain.refs import Actor

log = logging.getLogger(__name__)

CAPABILITY = "operator_auth"
_FORBIDDEN_ALGORITHMS = frozenset({"none", "HS256", "HS384", "HS512"})
_MAX_TOKEN_CHARS = 16_384
_MAX_DOCUMENT_BYTES = 512 * 1024


@dataclass(frozen=True, slots=True)
class Principal:
    """An authenticated operator: who (``actor``), what (``roles``), where (``portfolios``,
    ``None`` meaning every portfolio) and until when (``expires_at``)."""

    actor: Actor
    roles: frozenset[Role]
    portfolios: frozenset[str] | None
    expires_at: datetime
    claims: Mapping[str, Any] = field(default_factory=dict, repr=False)

    def has_any(self, roles: Sequence[Role]) -> bool:
        return bool(self.roles.intersection(roles))

    def require_any(self, roles: Sequence[Role], action: str) -> None:
        if not self.has_any(roles):
            needed = ", ".join(r.value for r in roles)
            raise AuthorizationError(f"{action} requires one of the roles: {needed}")

    def can_access(self, portfolio_slug: str) -> bool:
        return self.portfolios is None or portfolio_slug in self.portfolios


def claim_at(claims: Mapping[str, Any], path: str) -> Any:
    """Value at a dotted path (``realm_access.roles``); ``None`` if any segment is missing.
    A key containing dots is matched literally first (some issuers use URL-like claim
    names such as ``https://example.com/roles``)."""
    if path in claims:
        return claims[path]
    node: Any = claims
    for part in path.split("."):
        if not isinstance(node, Mapping) or part not in node:
            return None
        node = node[part]
    return node


def _strings(value: Any) -> list[str]:
    if isinstance(value, str):
        return value.split()
    if isinstance(value, list | tuple):
        return [v for v in value if isinstance(v, str)]
    return []


def map_roles(claims: Mapping[str, Any], roles_claim: str) -> frozenset[Role]:
    known = {r.value: r for r in Role}
    return frozenset(known[s] for s in _strings(claim_at(claims, roles_claim)) if s in known)


def actor_for(claims: Mapping[str, Any], roles: frozenset[Role], name_claim: str) -> Actor:
    sub = str(claims["sub"])
    name = claims.get(name_claim) or claims.get("preferred_username") or sub
    # A principal that holds only the on-call role acts as on-call; anyone with an office
    # role acts as an operator. The workflow records the kind with every decision.
    office = {Role.OPERATOR, Role.APPROVER, Role.ADMIN}
    kind = ActorKind.ON_CALL if Role.ON_CALL in roles and not roles & office else ActorKind.OPERATOR
    return Actor(kind, sub, str(name)[:200], tuple(sorted(r.value for r in roles)))


_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})


def _fetchable(url: str, *, allow_loopback_http: bool) -> bool:
    """Key material is fetched over https only. Plain http is accepted solely for a
    loopback issuer (a local identity provider during development), and only when the
    caller allows it; a prefix test such as ``http://localhost`` would also admit
    ``http://localhost.attacker.example``."""
    try:
        parts = urlsplit(url)
        host = parts.hostname
    except ValueError:
        return False
    if parts.scheme == "https":
        return bool(host)
    return allow_loopback_http and parts.scheme == "http" and host in _LOOPBACK_HOSTS


class OidcVerifier:
    def __init__(
        self,
        settings: OidcSettings,
        *,
        http: httpx.AsyncClient,
        clock: Callable[[], float] = time.time,
        leeway_s: float = 30.0,
        min_refresh_interval_s: float = 30.0,
        portfolios_claim: str | None = None,
        require_portfolio_scope: bool = True,
        allow_loopback_http: bool = False,
        fetch_timeout_s: float = 5.0,
    ) -> None:
        if not settings.issuer or not settings.audience:
            raise CapabilityUnavailable(
                CAPABILITY, "missing RELAY_OIDC__ISSUER, RELAY_OIDC__AUDIENCE"
            )
        algorithms = [a for a in settings.algorithms if a not in _FORBIDDEN_ALGORITHMS]
        if not algorithms:
            raise CapabilityUnavailable(
                CAPABILITY, "RELAY_OIDC__ALGORITHMS allows no asymmetric algorithm"
            )
        self._issuer = settings.issuer
        self._audience = settings.audience
        self._algorithms = algorithms
        self._roles_claim = settings.roles_claim
        self._name_claim = settings.subject_name_claim
        self._cache_s = float(settings.jwks_cache_s)
        self._http = http
        self._clock = clock
        self._leeway = leeway_s
        self._min_refresh = min_refresh_interval_s
        self._portfolios_claim = portfolios_claim or settings.portfolios_claim
        self._require_scope = require_portfolio_scope
        self._timeout = fetch_timeout_s
        self._allow_loopback_http = allow_loopback_http
        self._jwks_uri: str | None = None
        self._keys: dict[str, PyJWK] = {}
        self._fetched_at: float | None = None
        self._lock = asyncio.Lock()

    @property
    def issuer(self) -> str:
        return self._issuer

    @property
    def audience(self) -> str:
        return self._audience

    def describe_scope(self) -> str:
        """One line on how portfolio scope is enforced (reported by ``/v1/capabilities``)."""
        if self._require_scope:
            return (
                f"portfolio scope required: tokens must carry '{self._portfolios_claim}' "
                "(portfolio slugs, or '*' for all); tokens without it are refused"
            )
        return (
            f"portfolio scope not required: tokens without '{self._portfolios_claim}' "
            "may access every portfolio"
        )

    # --- key material --------------------------------------------------------------------

    async def _get_json(self, url: str, what: str) -> dict[str, Any]:
        if not _fetchable(url, allow_loopback_http=self._allow_loopback_http):
            raise ProviderError("oidc", f"{what} URL must be https: {url}")
        try:
            response = await self._http.get(url, timeout=self._timeout)
        except httpx.HTTPError as exc:
            raise ProviderError("oidc", f"fetching {what} failed: {type(exc).__name__}",
                                retryable=True) from exc  # fmt: skip
        if response.status_code != 200:
            raise ProviderError(
                "oidc", f"fetching {what} returned HTTP {response.status_code}",
                status=response.status_code, retryable=response.status_code >= 500,
            )  # fmt: skip
        if len(response.content) > _MAX_DOCUMENT_BYTES:
            raise ProviderError("oidc", f"{what} is too large")
        try:
            data = response.json()
        except ValueError as exc:
            raise ProviderError("oidc", f"{what} is not JSON") from exc
        if not isinstance(data, dict):
            raise ProviderError("oidc", f"{what} is not a JSON object")
        return data

    async def _discover(self) -> str:
        if self._jwks_uri is None:
            url = self._issuer.rstrip("/") + "/.well-known/openid-configuration"
            doc = await self._get_json(url, "discovery document")
            if doc.get("issuer") != self._issuer:
                raise ProviderError(
                    "oidc", "discovery document names a different issuer than configured"
                )
            jwks_uri = doc.get("jwks_uri")
            if not isinstance(jwks_uri, str) or not jwks_uri:
                raise ProviderError("oidc", "discovery document has no jwks_uri")
            self._jwks_uri = jwks_uri
        return self._jwks_uri

    async def _refresh(self) -> None:
        jwks = await self._get_json(await self._discover(), "JWKS")
        keys: dict[str, PyJWK] = {}
        for raw in jwks.get("keys") or []:
            if not isinstance(raw, dict) or raw.get("use", "sig") != "sig":
                continue
            kid = raw.get("kid")
            if not isinstance(kid, str):
                continue
            try:
                keys[kid] = PyJWK(raw)
            except jwt.PyJWTError:
                # Keys of types or curves this deployment cannot use are skipped; tokens
                # signed with them fail as "unknown key".
                log.info("skipping unusable JWKS key", extra={"kid": kid})
        self._keys = keys
        self._fetched_at = self._clock()

    async def key_for(self, kid: str) -> PyJWK:
        now = self._clock()
        fresh = self._fetched_at is not None and now - self._fetched_at < self._cache_s
        if fresh and kid in self._keys:
            return self._keys[kid]
        async with self._lock:
            now = self._clock()
            fetched = self._fetched_at
            expired = fetched is None or now - fetched >= self._cache_s
            unknown_may_refresh = kid not in self._keys and (
                fetched is None or now - fetched >= self._min_refresh
            )
            if expired or unknown_may_refresh:
                try:
                    await self._refresh()
                except ProviderError:
                    # Keep serving with the previous keys while the issuer is unreachable;
                    # only a cold cache turns into an outage.
                    if not self._keys:
                        raise
                    log.warning("JWKS refresh failed; using cached keys")
            key = self._keys.get(kid)
        if key is None:
            raise AuthenticationError("token signed with an unknown key")
        return key

    # --- verification ----------------------------------------------------------------------

    async def verify(self, token: str) -> Principal:
        if not token or len(token) > _MAX_TOKEN_CHARS:
            raise AuthenticationError("malformed bearer token")
        try:
            header = jwt.get_unverified_header(token)
        except jwt.PyJWTError as exc:
            raise AuthenticationError("malformed bearer token") from exc
        alg = header.get("alg")
        if alg not in self._algorithms:
            raise AuthenticationError("token algorithm is not accepted")
        kid = header.get("kid")
        if not isinstance(kid, str) or not kid:
            raise AuthenticationError("token has no key id")
        key = await self.key_for(kid)
        if key.algorithm_name != alg:
            raise AuthenticationError("token algorithm does not match its key")
        try:
            claims: dict[str, Any] = jwt.decode(
                token,
                key=key,
                algorithms=[alg],
                audience=self._audience,
                issuer=self._issuer,
                leeway=self._leeway,
                options={"require": ["exp", "iss", "aud", "sub"]},
            )
        except jwt.ExpiredSignatureError as exc:
            raise AuthenticationError("token has expired") from exc
        except jwt.ImmatureSignatureError as exc:
            raise AuthenticationError("token is not valid yet") from exc
        except jwt.InvalidAudienceError as exc:
            raise AuthenticationError("token audience is not accepted") from exc
        except jwt.InvalidIssuerError as exc:
            raise AuthenticationError("token issuer is not accepted") from exc
        except jwt.PyJWTError as exc:
            raise AuthenticationError("token is invalid") from exc
        roles = map_roles(claims, self._roles_claim)
        portfolios = self._portfolio_scope(claims)
        return Principal(
            actor=actor_for(claims, roles, self._name_claim),
            roles=roles,
            portfolios=portfolios,
            expires_at=datetime.fromtimestamp(float(claims["exp"]), UTC),
            claims=claims,
        )

    def _portfolio_scope(self, claims: Mapping[str, Any]) -> frozenset[str] | None:
        value = claim_at(claims, self._portfolios_claim)
        if value is None:
            if self._require_scope:
                # 403, not 401: the token is valid, it just grants no portfolio. The message
                # names the claim so the issuer's mapper can be fixed without guesswork.
                raise AuthorizationError(
                    f"token carries no portfolio scope claim '{self._portfolios_claim}'; "
                    "the issuer must list the portfolio slugs this account may access "
                    "(or '*' for all)"
                )
            return None
        slugs = frozenset(_strings(value))
        return None if "*" in slugs else slugs


def bearer_token(authorization: str | None) -> str:
    if not authorization:
        raise AuthenticationError("missing bearer token")
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        raise AuthenticationError("authorization header must use the Bearer scheme")
    return token.strip()


ANY_ROLE: tuple[Role, ...] = tuple(Role)

__all__ = [
    "ANY_ROLE",
    "CAPABILITY",
    "OidcVerifier",
    "Principal",
    "actor_for",
    "bearer_token",
    "claim_at",
    "map_roles",
]
