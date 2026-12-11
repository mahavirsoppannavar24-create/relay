"""OIDC bearer validation against a test issuer whose discovery document and JWKS are served
through httpx.MockTransport."""

from __future__ import annotations

import asyncio
import time

import jwt
import pytest

from relay.app.auth import (
    OidcVerifier,
    Principal,
    _fetchable,
    bearer_token,
    claim_at,
    map_roles,
)
from relay.config.settings import OidcSettings
from relay.domain.enums import ActorKind, Role
from relay.domain.errors import (
    AuthenticationError,
    AuthorizationError,
    CapabilityUnavailable,
    ProviderError,
)
from tests.app.oidc import AUDIENCE, ISSUER, TestIssuer


class Clock:
    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now


def verifier(
    issuer: TestIssuer,
    clock: Clock | None = None,
    *,
    require_portfolio_scope: bool = True,
    **settings: object,
) -> OidcVerifier:
    config = OidcSettings.model_validate({"issuer": ISSUER, "audience": AUDIENCE, **settings})
    return OidcVerifier(
        config,
        http=issuer.http(),
        clock=clock or Clock(),
        min_refresh_interval_s=30,
        require_portfolio_scope=require_portfolio_scope,
    )


async def test_valid_token_yields_principal_with_mapped_roles() -> None:
    issuer = TestIssuer()
    v = verifier(issuer)
    p = await v.verify(issuer.token(["operator", "approver", "unrelated-role"], sub="u-9"))
    assert p.roles == frozenset({Role.OPERATOR, Role.APPROVER})
    assert p.actor.kind is ActorKind.OPERATOR
    assert p.actor.id == "u-9"
    assert p.actor.display_name == "Pat Operator"
    assert p.actor.roles == ("approver", "operator")
    assert p.portfolios is None
    assert p.expires_at.timestamp() > time.time()


async def test_on_call_only_principal_acts_as_on_call() -> None:
    issuer = TestIssuer()
    p = await verifier(issuer).verify(issuer.token(["on_call"]))
    assert p.actor.kind is ActorKind.ON_CALL


async def test_roles_from_dotted_claim_path() -> None:
    issuer = TestIssuer()
    v = verifier(issuer, roles_claim="realm_access.roles")
    p = await v.verify(issuer.token(["admin"], roles_at="realm_access.roles"))
    assert p.roles == frozenset({Role.ADMIN})
    assert claim_at({"a.b": 1, "a": {"b": 2}}, "a.b") == 1
    assert map_roles({"roles": "viewer operator nope"}, "roles") == {Role.VIEWER, Role.OPERATOR}


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"expires_in": -120}, "expired"),
        ({"audience": "someone-else"}, "audience"),
        ({"issuer": "https://evil.example.test"}, "issuer"),
        ({"not_before": time.time() + 3600}, "not valid yet"),
    ],
)
async def test_rejected_claims(kwargs: dict[str, object], message: str) -> None:
    issuer = TestIssuer()
    with pytest.raises(AuthenticationError, match=message):
        await verifier(issuer).verify(issuer.token(**kwargs))  # type: ignore[arg-type]


async def test_small_clock_skew_is_tolerated() -> None:
    issuer = TestIssuer()
    p = await verifier(issuer).verify(issuer.token(expires_in=-10))
    assert isinstance(p, Principal)


async def test_symmetric_and_none_algorithms_are_refused() -> None:
    issuer = TestIssuer()
    v = verifier(issuer, algorithms=["RS256", "HS256"])
    # An attacker signs with HMAC using the public key as the secret.
    forged = jwt.encode(
        {"iss": ISSUER, "aud": AUDIENCE, "sub": "x", "exp": int(time.time()) + 60},
        "public-key-material-as-secret-0123456789abcdef",
        algorithm="HS256",
        headers={"kid": "k1"},
    )
    with pytest.raises(AuthenticationError, match="algorithm"):
        await v.verify(forged)
    unsigned = jwt.encode(
        {"iss": ISSUER, "aud": AUDIENCE, "sub": "x", "exp": int(time.time()) + 60},
        "",
        algorithm="none",
        headers={"kid": "k1"},
    )
    with pytest.raises(AuthenticationError):
        await v.verify(unsigned)


async def test_tampered_signature_is_rejected() -> None:
    issuer = TestIssuer()
    token = issuer.token(["viewer"])
    head, payload, sig = token.split(".")
    other = issuer.token(["admin"]).split(".")[1]
    with pytest.raises(AuthenticationError, match="invalid"):
        await verifier(issuer).verify(f"{head}.{other}.{sig}")
    assert payload != other


async def test_unknown_kid_refreshes_once_then_rate_limits() -> None:
    issuer = TestIssuer()
    clock = Clock()
    v = verifier(issuer, clock)
    await v.verify(issuer.token(kid="k1"))
    assert issuer.fetches == {"discovery": 1, "jwks": 1}

    issuer.rotate("k2")
    # Immediately after a fetch a new kid does not trigger another one (forged-kid storms).
    with pytest.raises(AuthenticationError, match="unknown key"):
        await v.verify(issuer.token(kid="k2"))
    assert issuer.fetches["jwks"] == 1

    clock.now += 31
    p = await v.verify(issuer.token(kid="k2"))
    assert p.actor.id == "user-1"
    assert issuer.fetches == {"discovery": 1, "jwks": 2}
    # The retired key no longer verifies, and cached keys need no further fetch.
    with pytest.raises(AuthenticationError, match="unknown key"):
        await v.verify(issuer.token(kid="k1"))
    await v.verify(issuer.token(kid="k2"))
    assert issuer.fetches["jwks"] == 2


async def test_cache_expiry_refetches_and_survives_issuer_outage() -> None:
    issuer = TestIssuer()
    clock = Clock()
    v = verifier(issuer, clock, jwks_cache_s=60)
    await v.verify(issuer.token())
    clock.now += 61
    issuer.available = False
    # Expired cache + unreachable issuer: keep using the cached keys.
    await v.verify(issuer.token())
    issuer.available = True
    clock.now += 61
    await v.verify(issuer.token())
    assert issuer.fetches["jwks"] == 2


async def test_cold_cache_with_unreachable_issuer_is_a_provider_error() -> None:
    issuer = TestIssuer(available=False)
    with pytest.raises(ProviderError):
        await verifier(issuer).verify(issuer.token())


async def test_discovery_issuer_mismatch_is_refused() -> None:
    issuer = TestIssuer(discovery_issuer="https://other.example.test")
    with pytest.raises(ProviderError, match="different issuer"):
        await verifier(issuer).verify(issuer.token())


async def test_concurrent_first_requests_fetch_keys_once() -> None:
    issuer = TestIssuer()
    v = verifier(issuer)
    tokens = [issuer.token(sub=f"u{i}") for i in range(20)]
    principals = await asyncio.gather(*(v.verify(t) for t in tokens))
    assert {p.actor.id for p in principals} == {f"u{i}" for i in range(20)}
    assert issuer.fetches == {"discovery": 1, "jwks": 1}


async def test_portfolio_scope_claim() -> None:
    issuer = TestIssuer()
    v = verifier(issuer)
    scoped = await v.verify(issuer.token(portfolios=["north", "south"]))
    assert scoped.portfolios == frozenset({"north", "south"})
    assert scoped.can_access("north")
    assert not scoped.can_access("east")
    star = await v.verify(issuer.token(portfolios=["*"]))
    assert star.portfolios is None


async def test_portfolio_scope_claim_path_is_configurable() -> None:
    issuer = TestIssuer()
    v = verifier(issuer, portfolios_claim="ext.relay.portfolios")
    scoped = await v.verify(
        issuer.token(portfolios=None, extra={"ext": {"relay": {"portfolios": ["north"]}}})
    )
    assert scoped.portfolios == frozenset({"north"})
    # The default claim name is no longer consulted once another path is configured: a
    # token carrying only that one has no scope at all.
    with pytest.raises(AuthorizationError, match=r"ext\.relay\.portfolios"):
        await v.verify(issuer.token(portfolios=["south"]))


async def test_token_without_portfolio_claim_is_refused() -> None:
    # The issuer has no mapper for the claim: the token is otherwise valid (admin even), but
    # it must not fall open to every portfolio.
    issuer = TestIssuer()
    v = verifier(issuer)
    with pytest.raises(AuthorizationError, match="no portfolio scope claim 'relay_portfolios'"):
        await v.verify(issuer.token(["admin", "approver"], portfolios=None))
    assert "required" in v.describe_scope()


@pytest.mark.parametrize("value", [[], "", 7, {"north": True}, [None, 3]])
async def test_empty_or_malformed_portfolio_claim_grants_nothing(value: object) -> None:
    issuer = TestIssuer()
    p = await verifier(issuer).verify(
        issuer.token(portfolios=None, extra={"relay_portfolios": value})
    )
    assert p.portfolios == frozenset()
    assert not p.can_access("north")


async def test_unscoped_deployment_must_opt_out_explicitly() -> None:
    issuer = TestIssuer()
    v = verifier(issuer, require_portfolio_scope=False)
    unscoped = await v.verify(issuer.token(portfolios=None))
    assert unscoped.portfolios is None
    assert unscoped.can_access("any-portfolio")
    # A token that does carry the claim is still limited by it.
    scoped = await v.verify(issuer.token(portfolios=["north"]))
    assert scoped.portfolios == frozenset({"north"})
    assert "not required" in v.describe_scope()


async def test_role_requirement() -> None:
    issuer = TestIssuer()
    p = await verifier(issuer).verify(issuer.token(["viewer"]))
    p.require_any([Role.VIEWER], "reading")
    with pytest.raises(AuthorizationError, match="approver"):
        p.require_any([Role.APPROVER], "approving")


def test_header_parsing_and_configuration() -> None:
    assert bearer_token("Bearer abc") == "abc"
    assert bearer_token("bearer  abc ") == "abc"
    for bad in (None, "", "Basic abc", "Bearer "):
        with pytest.raises(AuthenticationError):
            bearer_token(bad)
    with pytest.raises(CapabilityUnavailable, match="RELAY_OIDC__ISSUER"):
        OidcVerifier(OidcSettings(), http=TestIssuer().http())
    with pytest.raises(CapabilityUnavailable, match="asymmetric"):
        OidcVerifier(
            OidcSettings(issuer=ISSUER, audience=AUDIENCE, algorithms=["HS256"]),
            http=TestIssuer().http(),
        )


@pytest.mark.parametrize(
    ("url", "allow_loopback", "accepted"),
    [
        ("https://issuer.example.test/jwks", False, True),
        ("http://localhost:8080/jwks", True, True),
        ("http://127.0.0.1/jwks", True, True),
        ("http://[::1]:8080/jwks", True, True),
        ("http://localhost:8080/jwks", False, False),
        ("http://localhost.attacker.example/jwks", True, False),
        ("http://localhost@attacker.example/jwks", True, False),
        ("http://issuer.example.test/jwks", True, False),
        ("ftp://localhost/jwks", True, False),
        ("https:///jwks", True, False),
    ],
)
def test_key_material_urls_must_be_https_or_an_allowed_loopback(
    url: str, allow_loopback: bool, accepted: bool
) -> None:
    assert _fetchable(url, allow_loopback_http=allow_loopback) is accepted
