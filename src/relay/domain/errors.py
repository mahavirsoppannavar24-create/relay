"""Typed error hierarchy shared by every component.

Errors carry a stable machine-readable ``code`` (used by the HTTP layer and logs) and two
flags that drive retry behaviour everywhere I/O happens:

* ``retryable`` -- repeating the same request may succeed.
* ``ambiguous`` -- the request may already have taken effect at the remote side (e.g. a
  timeout after the request body was sent). Callers must not blindly retry a non-idempotent
  operation that failed ambiguously; they must reconcile first.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass


class RelayError(Exception):
    code: str = "relay_error"
    retryable: bool = False
    ambiguous: bool = False

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class ConfigurationError(RelayError):
    """A capability was used but its configuration is missing or invalid."""

    code = "configuration_error"

    def __init__(self, capability: str, problems: Sequence[str]) -> None:
        self.capability = capability
        self.problems = tuple(problems)
        super().__init__(f"{capability} is not configured: {'; '.join(self.problems)}")


class CapabilityUnavailable(RelayError):
    """A capability is deliberately unavailable (not configured, disabled, or degraded)."""

    code = "capability_unavailable"

    def __init__(self, capability: str, reason: str) -> None:
        self.capability = capability
        self.reason = reason
        super().__init__(f"{capability} is unavailable: {reason}")


class InvalidInput(RelayError):
    code = "invalid_input"

    def __init__(self, message: str, *, field_errors: Mapping[str, str] | None = None) -> None:
        super().__init__(message)
        self.field_errors = dict(field_errors or {})


class NotFound(RelayError):
    code = "not_found"


class Conflict(RelayError):
    """State conflict: optimistic-concurrency failure or an illegal state transition."""

    code = "conflict"


class IdempotencyConflict(Conflict):
    """The idempotency key was reused with a different request payload."""

    code = "idempotency_conflict"


class AuthenticationError(RelayError):
    code = "unauthenticated"


class SignatureInvalid(AuthenticationError):
    """A webhook or WebSocket handshake signature did not verify."""

    code = "signature_invalid"


class AuthorizationError(RelayError):
    code = "forbidden"


class ProviderError(RelayError):
    """Failure talking to an external provider (carrier, STT, TTS, LLM, PMS, messaging)."""

    code = "provider_error"

    def __init__(
        self,
        provider: str,
        message: str,
        *,
        status: int | None = None,
        retryable: bool = False,
        ambiguous: bool = False,
        provider_code: str | None = None,
    ) -> None:
        super().__init__(f"{provider}: {message}")
        self.provider = provider
        self.status = status
        self.retryable = retryable
        self.ambiguous = ambiguous
        self.provider_code = provider_code


class ProviderTimeout(ProviderError):
    code = "provider_timeout"

    def __init__(self, provider: str, message: str, *, ambiguous: bool) -> None:
        super().__init__(provider, message, retryable=True, ambiguous=ambiguous)


class RateLimited(ProviderError):
    code = "rate_limited"

    def __init__(self, provider: str, message: str, *, retry_after_s: float | None) -> None:
        super().__init__(provider, message, status=429, retryable=True)
        self.retry_after_s = retry_after_s


class TransportClosed(RelayError):
    """The media transport is closed; no further audio can be sent."""

    code = "transport_closed"


@dataclass(frozen=True, slots=True)
class PolicyViolation:
    path: str
    message: str


class PolicyInvalid(RelayError):
    """A policy document failed schema or cross-reference validation."""

    code = "policy_invalid"

    def __init__(self, violations: Sequence[PolicyViolation]) -> None:
        self.violations = tuple(violations)
        lines = "; ".join(f"{v.path}: {v.message}" for v in self.violations)
        super().__init__(f"policy is invalid: {lines}")
