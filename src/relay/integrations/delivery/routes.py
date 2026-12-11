"""Messaging webhooks: inbound SMS, SMS status callbacks, inbound e-mail.

Each handler authenticates the request first, then does exactly one short transaction
(record the inbound message, or apply the status callback) and acknowledges. Routing of
inbound messages happens later in the inbox processor, so provider timeouts are met no
matter how slow the downstream systems are.

Authentication:

* Twilio: ``X-Twilio-Signature`` over the public URL (``RELAY_HTTP__PUBLIC_BASE_URL`` + the
  request path and query, never the Host header a proxy may have rewritten) and the form
  parameters.
* SendGrid Inbound Parse: the URL carries a secret path segment
  (``RELAY_SENDGRID__INBOUND_TOKEN``) compared in constant time. When the Parse setting has
  a security policy with signature verification and its public key is configured
  (``RELAY_SENDGRID__INBOUND_PUBLIC_KEY``), every request must also carry a valid, fresh
  ECDSA signature over the raw body; the path token alone is a static bearer secret that
  ends up in proxy and APM logs, so the signature is what an exposed token cannot forge.

Inbound e-mail sender authenticity is a separate question from request authenticity: the
From header is chosen by the sender. The route evaluates SendGrid's SPF/DKIM results
(``SenderAuthentication``), logs the verdict and records it with the message; the inbox
router acts on it by not treating an unverified From address as the tenant or vendor it
names.

Failure to authenticate -> 403 and ``relay.webhook.rejected``. A capability that is not
configured -> 503 naming the missing settings. Storage failure or timeout -> 503, so a
provider that retries (SendGrid) or has a fallback URL (Twilio) gets another chance;
answering 2xx without having recorded the message would lose it.
"""

from __future__ import annotations

import asyncio
import hmac
import logging
import uuid
from collections.abc import Awaitable, Callable

import asyncpg
from cryptography.hazmat.primitives.asymmetric import ec
from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse
from starlette.types import Message

from relay.config.settings import Settings
from relay.domain.clock import Clock, SystemClock
from relay.domain.enums import Channel
from relay.domain.errors import InvalidInput, SignatureInvalid
from relay.integrations.delivery import twilio_sms
from relay.integrations.delivery.sendgrid import (
    SIGNATURE_HEADER,
    TIMESTAMP_HEADER,
    decode_declared_charsets,
    load_inbound_public_key,
    parse_inbound_email,
    verify_inbound_signature,
)
from relay.integrations.signatures import TwilioSigningSecrets, verify_twilio
from relay.observability import names
from relay.observability.instruments import counter
from relay.storage.db import Connection, Database
from relay.storage.inbox import InboundMessage, record_inbound

log = logging.getLogger(__name__)

EMPTY_TWIML = '<?xml version="1.0" encoding="UTF-8"?><Response/>'
STORAGE_TIMEOUT_S = 8.0
"""Well inside Twilio's 15 s webhook timeout."""
MAX_TEXT_PART_BYTES = 5 * 1024 * 1024
"""Largest non-file form part (``text``, ``html``, ``headers``) parsed from an inbound
e-mail. Those parts are decoded into memory; resident mail is far smaller, and a part above
this is refused (400) rather than parsed. Attachments are file parts, bounded only by
``MAX_INBOUND_EMAIL_BYTES``."""
MAX_INBOUND_EMAIL_BYTES = 40 * 1024 * 1024
"""SendGrid limits a received message to 30 MB including attachments; the multipart
envelope adds a little. The raw body is buffered once, for signature verification."""
MAX_TWILIO_MEDIA = 10


class _BodyTooLarge(Exception):
    pass


async def _read_body(request: Request, limit: int) -> bytes:
    declared = request.headers.get("content-length")
    if declared is not None and declared.isdigit() and int(declared) > limit:
        raise _BodyTooLarge
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > limit:
            raise _BodyTooLarge
        chunks.append(chunk)
    return b"".join(chunks)


def _replayed(request: Request, body: bytes) -> Request:
    """A request over the same scope whose body is ``body``: the form is parsed from exactly
    the bytes whose signature was verified."""
    sent = False

    async def receive() -> Message:
        nonlocal sent
        if sent:
            return {"type": "http.disconnect"}
        sent = True
        return {"type": "http.request", "body": body, "more_body": False}

    return Request(request.scope, receive)


def _inbound_public_key(
    settings: Settings, explicit: str | None
) -> ec.EllipticCurvePublicKey | None:
    raw = explicit if explicit is not None else settings.sendgrid.inbound_public_key
    if not raw:
        return None
    try:
        return load_inbound_public_key(raw)
    except ValueError as exc:
        # A configured but unusable key must stop startup, not silently disable checking.
        raise ValueError(f"RELAY_SENDGRID__INBOUND_PUBLIC_KEY: {exc}") from None


def _unavailable(capability: str, missing: list[str]) -> Response:
    return JSONResponse(
        {"error": "capability_unavailable", "capability": capability, "missing": missing},
        status_code=503,
    )


def _rejected(provider: str, reason: str) -> Response:
    counter(names.M_WEBHOOK_REJECTED).add(1, {names.ATTR_PROVIDER: provider})
    log.warning("webhook rejected", extra={"provider": provider, "reason": reason})
    return Response(status_code=403)


def _storage_failed(provider: str, exc: BaseException) -> Response:
    log.error(
        "webhook could not be recorded",
        extra={"provider": provider, "error": type(exc).__name__},
    )
    return Response(status_code=503)


async def _endpoint_portfolio(conn: Connection, channel: str, address: str) -> uuid.UUID | None:
    value = await conn.fetchval(
        "SELECT portfolio_id FROM channel_endpoints"
        " WHERE channel = $1 AND lower(address) = lower($2)",
        channel,
        address,
    )
    return value if isinstance(value, uuid.UUID) else None


def messaging_router(
    settings: Settings,
    db: Database,
    *,
    clock: Clock | None = None,
    sendgrid_inbound_public_key: str | None = None,
) -> APIRouter:
    """``sendgrid_inbound_public_key`` overrides ``settings.sendgrid.inbound_public_key``."""
    router = APIRouter(tags=["webhooks"])
    wall = clock or SystemClock()
    inbound_key = _inbound_public_key(settings, sendgrid_inbound_public_key)

    def twilio_secrets() -> TwilioSigningSecrets | list[str]:
        missing = []
        if settings.twilio.auth_token is None:
            missing.append("RELAY_TWILIO__AUTH_TOKEN")
        if not settings.http.public_base_url:
            missing.append("RELAY_HTTP__PUBLIC_BASE_URL")
        if missing:
            return missing
        assert settings.twilio.auth_token is not None
        return TwilioSigningSecrets(
            auth_token=settings.twilio.auth_token.get_secret_value(),
            shared_keys={
                k: v.get_secret_value() for k, v in settings.twilio.shared_signing_keys.items()
            },
        )

    def public_url(request: Request) -> str:
        base = settings.http.public_base_url or ""
        query = request.url.query
        return f"{base}{request.url.path}" + (f"?{query}" if query else "")

    async def verified_twilio_form(
        request: Request, capability: str
    ) -> tuple[dict[str, str], Response | None]:
        secrets = twilio_secrets()
        if isinstance(secrets, list):
            return {}, _unavailable(capability, secrets)
        form = await request.form()
        try:
            params: dict[str, list[str]] = {}
            for key, value in form.multi_items():
                if isinstance(value, str):
                    params.setdefault(key, []).append(value)
            verify_twilio(
                secrets,
                url=public_url(request),
                signature=request.headers.get("x-twilio-signature"),
                params=params,
                settings_header=request.headers.get("x-twilio-webhooks-signature-settings"),
            )
        except SignatureInvalid as exc:
            return {}, _rejected("twilio", exc.message)
        finally:
            await form.close()
        return {k: v[0] for k, v in params.items()}, None

    async def bounded(work: Callable[[], Awaitable[Response]], provider: str) -> Response:
        try:
            async with asyncio.timeout(STORAGE_TIMEOUT_S):
                return await work()
        except (TimeoutError, OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
            return _storage_failed(provider, exc)

    @router.post("/webhooks/twilio/sms")
    async def twilio_inbound_sms(request: Request) -> Response:
        fields, rejection = await verified_twilio_form(request, "messaging.sms.inbound")
        if rejection is not None:
            return rejection
        sid = fields.get("MessageSid") or fields.get("SmsMessageSid")
        to, sender = fields.get("To", ""), fields.get("From", "")
        if not sid or not to or not sender:
            log.warning("Twilio inbound SMS without MessageSid/To/From; ignored")
            return Response(EMPTY_TWIML, media_type="text/xml")
        media: list[dict[str, str]] = []
        try:
            num_media = min(int(fields.get("NumMedia", "0") or 0), MAX_TWILIO_MEDIA)
        except ValueError:
            num_media = 0
        for i in range(num_media):
            url = fields.get(f"MediaUrl{i}")
            if url:
                media.append({"url": url, "content_type": fields.get(f"MediaContentType{i}", "")})

        async def record() -> Response:
            async with db.transaction() as conn:
                portfolio = await _endpoint_portfolio(conn, Channel.SMS.value, to)
                if portfolio is None:
                    # Acknowledge: Twilio retrying a message for a number we do not route
                    # cannot succeed. Logged without the sender's number.
                    log.warning("inbound SMS to an unrouted number", extra={"message_sid": sid})
                    return Response(EMPTY_TWIML, media_type="text/xml")
                result = await record_inbound(
                    conn,
                    InboundMessage(
                        portfolio_id=portfolio,
                        provider="twilio",
                        provider_message_id=sid,
                        channel=Channel.SMS,
                        from_address=sender,
                        to_address=to,
                        body=fields.get("Body", ""),
                        media=media,
                        received_at=wall.now(),
                    ),
                )
            log.info(
                "inbound SMS recorded",
                extra={"inbox_id": str(result.id), "duplicate": not result.created},
            )
            return Response(EMPTY_TWIML, media_type="text/xml")

        return await bounded(record, "twilio")

    @router.post("/webhooks/twilio/sms-status")
    async def twilio_sms_status(request: Request) -> Response:
        fields, rejection = await verified_twilio_form(request, "messaging.sms")
        if rejection is not None:
            return rejection
        try:
            outbox_id = uuid.UUID(request.query_params.get("outbox_id", ""))
        except ValueError:
            log.warning("authentic status callback without a valid outbox_id; ignored")
            return Response(status_code=204)
        sid = fields.get("MessageSid") or fields.get("SmsSid")
        status = fields.get("MessageStatus") or fields.get("SmsStatus")
        if not sid or not status:
            return Response(status_code=204)
        callback = twilio_sms.StatusCallback(
            outbox_id=outbox_id,
            message_sid=sid,
            message_status=status,
            error_code=fields.get("ErrorCode") or None,
        )

        async def apply() -> Response:
            async with db.transaction() as conn:
                result = await twilio_sms.apply_status_callback(conn, callback, now=wall.now())
            log.info(
                "Twilio status callback",
                extra={"outbox_id": str(outbox_id), "status": status, "result": result.value},
            )
            return Response(status_code=204)

        return await bounded(apply, "twilio")

    @router.post("/webhooks/sendgrid/inbound/{token}")
    async def sendgrid_inbound(token: str, request: Request) -> Response:
        if settings.sendgrid.inbound_token is None:
            return _unavailable("messaging.email.inbound", ["RELAY_SENDGRID__INBOUND_TOKEN"])
        expected = settings.sendgrid.inbound_token.get_secret_value().encode()
        if not hmac.compare_digest(token.encode(), expected):
            return _rejected("sendgrid", "inbound path token mismatch")
        try:
            raw = await _read_body(request, MAX_INBOUND_EMAIL_BYTES)
        except _BodyTooLarge:
            log.warning("inbound e-mail exceeds the size limit; refused")
            return Response(status_code=413)
        if inbound_key is not None:
            try:
                verify_inbound_signature(
                    inbound_key,
                    body=raw,
                    signature=request.headers.get(SIGNATURE_HEADER),
                    timestamp=request.headers.get(TIMESTAMP_HEADER),
                    now=wall.now().timestamp(),
                )
            except SignatureInvalid as exc:
                return _rejected("sendgrid", exc.message)
        form = await _replayed(request, raw).form(max_part_size=MAX_TEXT_PART_BYTES)
        try:
            text_fields = {k: v for k, v in form.items() if isinstance(v, str)}
        finally:
            await form.close()
        text_fields = decode_declared_charsets(
            raw, request.headers.get("content-type", ""), text_fields
        )
        try:
            email = parse_inbound_email(text_fields)
        except InvalidInput as exc:
            log.warning("unusable inbound e-mail ignored", extra={"reason": exc.message})
            return Response(status_code=200)
        sender = email.authentication
        sender_verified = sender is not None and sender.verified

        async def record() -> Response:
            async with db.transaction() as conn:
                portfolio: uuid.UUID | None = None
                recipient = ""
                for address in email.recipients:
                    portfolio = await _endpoint_portfolio(conn, Channel.EMAIL.value, address)
                    if portfolio is not None:
                        recipient = address
                        break
                if portfolio is None:
                    log.warning("inbound e-mail to an unrouted address")
                    return Response(status_code=200)
                media = [dict(a) for a in email.attachments]
                result = await record_inbound(
                    conn,
                    InboundMessage(
                        portfolio_id=portfolio,
                        provider="sendgrid",
                        provider_message_id=email.provider_message_id,
                        channel=Channel.EMAIL,
                        from_address=email.from_address,
                        to_address=recipient,
                        body=email.text,
                        subject=email.subject,
                        media=media,
                        received_at=wall.now(),
                        sender_verified=sender_verified,
                        sender_auth=sender.verdict if sender else "unknown",
                    ),
                )
            log.log(
                logging.INFO if sender_verified else logging.WARNING,
                "inbound e-mail recorded"
                + ("" if sender_verified else "; sender not authenticated by aligned SPF/DKIM"),
                extra={
                    "inbox_id": str(result.id),
                    "duplicate": not result.created,
                    "sender_verified": sender_verified,
                    "verdict": sender.verdict if sender else "unknown",
                },
            )
            return Response(status_code=200)

        return await bounded(record, "sendgrid")

    return router
