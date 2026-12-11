"""One JSON error shape for the operator API: ``{"code", "message", "details"}``.

``code`` is the stable machine-readable ``RelayError.code`` (clients branch on it);
``message`` is for humans; ``details`` carries structured context (missing settings,
policy violations, field errors). Internal errors never leak exception text.
"""

from __future__ import annotations

import logging
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from starlette.exceptions import HTTPException as StarletteHTTPException

from relay.domain.errors import (
    AuthenticationError,
    AuthorizationError,
    CapabilityUnavailable,
    ConfigurationError,
    Conflict,
    InvalidInput,
    NotFound,
    PolicyInvalid,
    ProviderError,
    RelayError,
)

log = logging.getLogger(__name__)


class ErrorBody(BaseModel):
    code: str
    message: str
    details: dict[str, Any] = Field(default_factory=dict)


def error_response(
    status: int,
    code: str,
    message: str,
    details: dict[str, Any] | None = None,
    *,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    body = ErrorBody(code=code, message=message, details=details or {})
    return JSONResponse(body.model_dump(), status_code=status, headers=headers)


class HttpStatusError(RelayError):
    """Protocol-level refusals with a specific HTTP status (413, 415) and no domain meaning."""

    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.code = code


def status_for(exc: RelayError) -> int:
    # Order matters: subclasses before their bases.
    if isinstance(exc, HttpStatusError):
        return exc.status
    if isinstance(exc, PolicyInvalid):
        return 422
    if isinstance(exc, InvalidInput):
        return 400
    if isinstance(exc, NotFound):
        return 404
    if isinstance(exc, Conflict):
        return 409
    if isinstance(exc, AuthenticationError):
        return 401
    if isinstance(exc, AuthorizationError):
        return 403
    if isinstance(exc, CapabilityUnavailable | ConfigurationError):
        return 503
    if isinstance(exc, ProviderError):
        # An ambiguous or retryable provider failure is the client's cue to retry with the
        # same Idempotency-Key; a permanent one is a bad gateway.
        return 503 if (exc.retryable or exc.ambiguous) else 502
    return 500


def details_for(exc: RelayError) -> dict[str, Any]:
    if isinstance(exc, PolicyInvalid):
        return {"violations": [{"path": v.path, "message": v.message} for v in exc.violations]}
    if isinstance(exc, InvalidInput):
        return {"fields": dict(exc.field_errors)} if exc.field_errors else {}
    if isinstance(exc, CapabilityUnavailable):
        return {"capability": exc.capability, "reason": exc.reason}
    if isinstance(exc, ConfigurationError):
        return {"capability": exc.capability, "problems": list(exc.problems)}
    if isinstance(exc, ProviderError):
        return {"provider": exc.provider, "retryable": exc.retryable, "ambiguous": exc.ambiguous}
    return {}


def relay_error_response(exc: RelayError) -> JSONResponse:
    status = status_for(exc)
    headers = {"WWW-Authenticate": 'Bearer realm="relay"'} if status == 401 else None
    if status == 503:
        headers = {"Retry-After": "5"}
    message = exc.message if status != 500 else "internal error"
    return error_response(status, exc.code, message, details_for(exc), headers=headers)


def _log_path(request: Request) -> str:
    """The matched route template (``/webhooks/sendgrid/inbound/{token}``) rather than the
    concrete path: some paths carry secrets (the Inbound Parse token) or identifiers that
    do not belong in logs. Unmatched requests log no path segments at all."""
    route = request.scope.get("route")
    template = getattr(route, "path", None)
    return template if isinstance(template, str) else "<unmatched>"


def install_error_handlers(app: FastAPI) -> None:
    async def on_relay_error(request: Request, exc: Exception) -> JSONResponse:
        assert isinstance(exc, RelayError)
        if status_for(exc) >= 500:
            log.warning(
                "request failed",
                extra={"path": _log_path(request), "error_code": exc.code},
            )
        return relay_error_response(exc)

    async def on_validation(request: Request, exc: Exception) -> JSONResponse:
        assert isinstance(exc, RequestValidationError)
        fields = {
            ".".join(str(p) for p in err.get("loc", ()) if p != "body"): str(err.get("msg", ""))
            for err in exc.errors()
        }
        return error_response(400, "invalid_input", "request validation failed", {"fields": fields})

    async def on_http(request: Request, exc: Exception) -> JSONResponse:
        assert isinstance(exc, StarletteHTTPException)
        code = {404: "not_found", 405: "method_not_allowed", 413: "payload_too_large"}.get(
            exc.status_code, "http_error"
        )
        return error_response(exc.status_code, code, str(exc.detail))

    async def on_unexpected(request: Request, exc: Exception) -> JSONResponse:
        log.exception("unhandled error", extra={"path": _log_path(request)})
        return error_response(500, "internal_error", "internal error")

    app.add_exception_handler(RelayError, on_relay_error)
    app.add_exception_handler(RequestValidationError, on_validation)
    app.add_exception_handler(StarletteHTTPException, on_http)
    app.add_exception_handler(Exception, on_unexpected)
