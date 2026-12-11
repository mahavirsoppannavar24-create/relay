"""A test OIDC issuer (tests only): RSA signing keys, a discovery document and a JWKS served
through ``httpx.MockTransport``, and a token factory."""

from __future__ import annotations

import json
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import httpx
import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

ISSUER = "https://issuer.example.test/realms/relay"
AUDIENCE = "relay-api"
DISCOVERY_URL = ISSUER + "/.well-known/openid-configuration"
JWKS_URL = ISSUER + "/protocol/openid-connect/certs"


def _new_key() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


@dataclass
class TestIssuer:
    __test__ = False  # not a pytest class

    keys: dict[str, rsa.RSAPrivateKey] = field(default_factory=dict)
    published: list[str] = field(default_factory=list)
    fetches: dict[str, int] = field(default_factory=lambda: {"discovery": 0, "jwks": 0})
    discovery_issuer: str = ISSUER
    available: bool = True

    def __post_init__(self) -> None:
        if not self.keys:
            self.add_key("k1")

    def add_key(self, kid: str, *, publish: bool = True) -> None:
        self.keys[kid] = _new_key()
        if publish:
            self.published.append(kid)

    def rotate(self, kid: str) -> None:
        """Publish a new key and retire every previous one (as an issuer rotation does)."""
        self.add_key(kid, publish=False)
        self.published = [kid]

    def jwks(self) -> dict[str, Any]:
        keys = []
        for kid in self.published:
            jwk = json.loads(RSAAlgorithm.to_jwk(self.keys[kid].public_key()))
            jwk.update({"kid": kid, "use": "sig", "alg": "RS256"})
            keys.append(jwk)
        return {"keys": keys}

    def handler(self, request: httpx.Request) -> httpx.Response:
        if not self.available:
            return httpx.Response(503)
        url = str(request.url)
        if url == DISCOVERY_URL:
            self.fetches["discovery"] += 1
            return httpx.Response(200, json={"issuer": self.discovery_issuer, "jwks_uri": JWKS_URL})
        if url == JWKS_URL:
            self.fetches["jwks"] += 1
            return httpx.Response(200, json=self.jwks())
        return httpx.Response(404)

    def http(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self.handler))

    def token(
        self,
        roles: Sequence[str] = ("viewer",),
        *,
        sub: str = "user-1",
        name: str = "Pat Operator",
        kid: str = "k1",
        audience: str = AUDIENCE,
        issuer: str = ISSUER,
        expires_in: float = 300,
        not_before: float | None = None,
        portfolios: Sequence[str] | None = ("*",),
        extra: dict[str, Any] | None = None,
        roles_at: str = "roles",
        algorithm: str = "RS256",
    ) -> str:
        """``portfolios=None`` omits the portfolio claim entirely (the issuer has no mapper);
        the default grants every portfolio explicitly."""
        now = time.time()
        claims: dict[str, Any] = {
            "iss": issuer,
            "aud": audience,
            "sub": sub,
            "name": name,
            "iat": int(now),
            "exp": int(now + expires_in),
        }
        if not_before is not None:
            claims["nbf"] = int(not_before)
        node = claims
        parts = roles_at.split(".")
        for part in parts[:-1]:
            node = node.setdefault(part, {})
        node[parts[-1]] = list(roles)
        if portfolios is not None:
            claims["relay_portfolios"] = list(portfolios)
        claims.update(extra or {})
        return jwt.encode(claims, self.keys[kid], algorithm=algorithm, headers={"kid": kid})

    def bearer(self, roles: Sequence[str] = ("viewer",), **kwargs: Any) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token(roles, **kwargs)}"}
