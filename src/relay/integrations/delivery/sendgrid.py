"""SendGrid: outbound e-mail (v3 Mail Send) and inbound e-mail (Inbound Parse).

Mail Send (https://www.twilio.com/docs/sendgrid/api-reference/mail-send/mail-send):
``POST https://api.sendgrid.com/v3/mail/send`` with ``Authorization: Bearer <key>`` and a JSON
body (``personalizations[].to[]``, ``from``, ``reply_to``, ``subject``, ``content[]``,
``headers``, ``custom_args``); ``202 Accepted`` means queued, not delivered. The message id
is read from the ``X-Message-Id`` response header. ``custom_args.outbox_id`` lets Event
Webhook data be joined back to the outbox row.

Mail Send has no idempotency key and SendGrid's message-search APIs (Email Activity / Email
Logs) are separately licensed add-ons, so an ambiguous send cannot be reconciled here:
``find_previous_delivery`` raises ``CapabilityUnavailable`` and the dispatcher's
``unverifiable`` policy decides between one marked resend and surfacing the row.

Inbound Parse (parsed mode) POSTs ``multipart/form-data`` with ``headers``, ``from``, ``to``,
``subject``, ``text``, ``html``, ``envelope`` (JSON), ``attachments``, ``attachment-info``
(JSON) and SendGrid's own sender checks: ``SPF`` (e.g. ``pass``), ``dkim`` (e.g.
``{@example.com : pass}``) and ``sender_ip``
(https://www.twilio.com/docs/sendgrid/for-developers/parsing-email/setting-up-the-inbound-parse-webhook).

Two separate questions are answered for every inbound e-mail:

* Did the POST come from SendGrid? A Parse webhook security policy with signature
  verification makes SendGrid sign each request with ECDSA (P-256, SHA-256) over the
  ``X-Twilio-Email-Event-Webhook-Timestamp`` header value followed by the raw request body,
  base64 DER signature in ``X-Twilio-Email-Event-Webhook-Signature``; the policy's public
  key is base64 DER (https://www.twilio.com/docs/sendgrid/for-developers/parsing-email/
  securing-your-parse-webhooks). ``verify_inbound_signature`` checks it over the raw bytes,
  before any form parsing. Accounts without a security policy are authenticated only by the
  secret path segment (see ``routes.py``).
* Is the sender who the From header says? The From header is chosen by whoever sent the
  mail. ``SenderAuthentication`` reports it as verified only when DKIM passed for a domain
  aligned with the From domain, or SPF passed for an envelope sender aligned with it (the
  DMARC rule, with relaxed alignment); anything else must not be treated as proof of
  identity.
"""

from __future__ import annotations

import base64
import binascii
import codecs
import hashlib
import json
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from email.parser import BytesParser, HeaderParser
from email.policy import HTTP as http_policy
from email.policy import default as default_policy
from email.utils import getaddresses
from html.parser import HTMLParser
from typing import Any

import httpx
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import load_der_public_key, load_pem_public_key

from relay.config.settings import SendGridSettings
from relay.domain.enums import OutboxChannel
from relay.domain.errors import (
    CapabilityUnavailable,
    ConfigurationError,
    InvalidInput,
    ProviderError,
    SignatureInvalid,
)
from relay.integrations.delivery.protocol import DeliveryReceipt, EmailPayload, OutboxItem
from relay.integrations.httpclient import HttpTimeouts, ProviderHttp, create_client

PROVIDER = "sendgrid"
DEFAULT_API_BASE_URL = "https://api.sendgrid.com"
MAX_INBOUND_BODY_CHARS = 200_000


def _sendgrid_errors(response: httpx.Response) -> tuple[str | None, str]:
    try:
        data = response.json()
    except ValueError:
        # 413 is documented to return an HTML page, not JSON.
        return None, response.text[:200]
    errors = data.get("errors") if isinstance(data, dict) else None
    if isinstance(errors, list) and errors:
        parts = []
        for err in errors:
            if isinstance(err, dict):
                where = f"{err['field']}: " if err.get("field") else ""
                parts.append(f"{where}{err.get('message', '')}")
        return None, "; ".join(parts)
    return None, str(data)


def _angle(message_id: str) -> str:
    message_id = message_id.strip()
    if not message_id.startswith("<"):
        message_id = f"<{message_id}>"
    return message_id


class SendGridDeliverer:
    """``Deliverer`` for the e-mail channel through SendGrid Mail Send."""

    def __init__(
        self,
        *,
        api_key: str,
        from_email: str,
        api_base_url: str = DEFAULT_API_BASE_URL,
        timeouts: HttpTimeouts | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._from = from_email
        client = create_client(
            timeouts=timeouts or HttpTimeouts(),
            base_url=api_base_url,
            headers={"Authorization": f"Bearer {api_key}"},
            transport=transport,
        )
        self._http = ProviderHttp(
            PROVIDER, client, secrets=[api_key], error_parser=_sendgrid_errors
        )

    @classmethod
    def from_settings(cls, settings: SendGridSettings, **kwargs: Any) -> SendGridDeliverer:
        problems = []
        if settings.api_key is None:
            problems.append("missing RELAY_SENDGRID__API_KEY")
        if not settings.from_email:
            problems.append("missing RELAY_SENDGRID__FROM_EMAIL")
        if problems:
            raise ConfigurationError("messaging.email", problems)
        assert settings.api_key is not None
        assert settings.from_email is not None
        kwargs.setdefault("api_base_url", settings.api_base_url)
        return cls(
            api_key=settings.api_key.get_secret_value(), from_email=settings.from_email, **kwargs
        )

    @property
    def channel(self) -> OutboxChannel:
        return OutboxChannel.EMAIL

    @property
    def provider(self) -> str:
        return PROVIDER

    @property
    def idempotent_retries(self) -> bool:
        return False

    async def aclose(self) -> None:
        await self._http.client.aclose()

    def build_request(self, item: OutboxItem) -> dict[str, Any]:
        payload = item.payload
        if not isinstance(payload, EmailPayload):
            raise ProviderError(PROVIDER, f"outbox item {item.id} is not an e-mail payload")
        body: dict[str, Any] = {
            "personalizations": [{"to": [{"email": payload.to}]}],
            "from": {"email": self._from},
            "subject": payload.subject,
            "content": [{"type": "text/plain", "value": payload.text}],
            "custom_args": {"outbox_id": str(item.id)},
        }
        if payload.reply_to:
            body["reply_to"] = {"email": payload.reply_to}
        if payload.in_reply_to:
            parent = _angle(payload.in_reply_to)
            body["headers"] = {"In-Reply-To": parent, "References": parent}
        return body

    async def deliver(self, item: OutboxItem) -> DeliveryReceipt:
        response = await self._http.request(
            "POST", "/v3/mail/send", json=self.build_request(item), expected=(202,)
        )
        message_id = response.headers.get("x-message-id")
        # 202 means accepted; a missing id must not turn into a resend. Fall back to the
        # outbox id, which SendGrid echoes back in event data through custom_args.
        return DeliveryReceipt(
            provider=PROVIDER, provider_message_id=message_id or f"outbox:{item.id}"
        )

    async def find_previous_delivery(self, item: OutboxItem) -> DeliveryReceipt | None:
        raise CapabilityUnavailable(
            "messaging.email.reconciliation",
            "SendGrid Mail Send has no idempotency key and message search requires a "
            "separately licensed add-on",
        )


# ---------------------------------------------------------------------------------------
# Inbound Parse


SIGNATURE_HEADER = "X-Twilio-Email-Event-Webhook-Signature"
TIMESTAMP_HEADER = "X-Twilio-Email-Event-Webhook-Timestamp"
SIGNATURE_TOLERANCE_S = 300.0
"""Replays inside the window are harmless: the inbox is unique on the Message-ID."""


def load_inbound_public_key(value: str) -> ec.EllipticCurvePublicKey:
    """Parse the security policy's public key (base64 DER as SendGrid returns it, or PEM).
    Raises ``ValueError`` for anything that is not a P-256 public key."""
    text = value.strip()
    try:
        if text.startswith("-----BEGIN"):
            key = load_pem_public_key(text.encode())
        else:
            key = load_der_public_key(base64.b64decode(text, validate=True))
    except (binascii.Error, ValueError, TypeError) as exc:
        raise ValueError(f"not a public key: {type(exc).__name__}") from None
    if not isinstance(key, ec.EllipticCurvePublicKey) or not isinstance(key.curve, ec.SECP256R1):
        raise ValueError("expected an ECDSA P-256 public key")
    return key


def verify_inbound_signature(
    key: ec.EllipticCurvePublicKey,
    *,
    body: bytes,
    signature: str | None,
    timestamp: str | None,
    now: float | None = None,
    tolerance_s: float = SIGNATURE_TOLERANCE_S,
) -> None:
    """Raise ``SignatureInvalid`` unless ``body`` (the raw request bytes, unparsed) carries a
    valid, fresh SendGrid signature."""
    if not signature or not timestamp:
        raise SignatureInvalid(f"missing {SIGNATURE_HEADER} or {TIMESTAMP_HEADER}")
    try:
        ts = int(timestamp.strip())
    except ValueError:
        raise SignatureInvalid(f"{TIMESTAMP_HEADER} is not an integer") from None
    current = time.time() if now is None else now
    if abs(current - ts) > tolerance_s:
        raise SignatureInvalid(f"{TIMESTAMP_HEADER} outside the accepted window")
    try:
        der = base64.b64decode(signature.strip(), validate=True)
        key.verify(der, timestamp.strip().encode() + body, ec.ECDSA(hashes.SHA256()))
    except (binascii.Error, ValueError, InvalidSignature):
        raise SignatureInvalid(f"{SIGNATURE_HEADER} does not verify") from None


_DKIM_RESULT = re.compile(r"@?([A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?)\s*:\s*([A-Za-z]+)")


def parse_dkim_results(value: str) -> tuple[tuple[str, str], ...]:
    """``{@example.com : pass}`` (several results comma-separated) -> ``(("example.com",
    "pass"),)``. Unparseable input yields no results, which counts as "no DKIM pass"."""
    return tuple(
        (domain.lower().rstrip("."), result.lower())
        for domain, result in _DKIM_RESULT.findall(value or "")
    )


def _domain_of(address: str | None) -> str:
    if not address or "@" not in address:
        return ""
    return address.rsplit("@", 1)[1].strip().strip(">").lower().rstrip(".")


def domains_aligned(authenticated: str, from_domain: str) -> bool:
    """Relaxed alignment without a public-suffix list: equal, or one is a subdomain of the
    other. Safe for authentication because a DKIM or SPF pass for a domain requires control
    of that domain's DNS, and a parent zone controls its subdomains."""
    if not authenticated or not from_domain:
        return False
    return (
        authenticated == from_domain
        or from_domain.endswith("." + authenticated)
        or authenticated.endswith("." + from_domain)
    )


@dataclass(frozen=True, slots=True)
class SenderAuthentication:
    """SendGrid's SPF/DKIM results for one inbound e-mail, judged against its From domain."""

    from_domain: str
    spf: str
    """SendGrid's ``SPF`` field, lower-cased; ``""`` when absent."""
    dkim: tuple[tuple[str, str], ...]
    envelope_from: str | None
    sender_ip: str | None

    @property
    def dkim_aligned(self) -> bool:
        return any(
            result == "pass" and domains_aligned(domain, self.from_domain)
            for domain, result in self.dkim
        )

    @property
    def spf_aligned(self) -> bool:
        return self.spf == "pass" and domains_aligned(
            _domain_of(self.envelope_from), self.from_domain
        )

    @property
    def verified(self) -> bool:
        """True only when the From address is backed by an aligned DKIM or SPF pass."""
        return self.dkim_aligned or self.spf_aligned

    @property
    def verdict(self) -> str:
        """Short, address-free description for logs and audit."""
        if self.dkim_aligned:
            return "pass:dkim"
        if self.spf_aligned:
            return "pass:spf"
        dkim = ",".join(r for _, r in self.dkim) or "none"
        return f"fail:spf={self.spf or 'none'};dkim={dkim}"


@dataclass(frozen=True, slots=True)
class InboundEmail:
    provider_message_id: str
    """The Message-ID header (angle brackets kept); ``sha256:<hex>`` of the raw header block
    when the message has none, so provider retries still map to the same key."""
    from_address: str
    from_name: str
    recipients: tuple[str, ...]
    """Envelope recipients (lower-cased), falling back to the To/Cc headers."""
    subject: str
    text: str
    in_reply_to: str | None = None
    attachments: tuple[dict[str, str], ...] = field(default_factory=tuple)
    authentication: SenderAuthentication | None = None
    """``None`` never happens for parsed posts; kept optional for hand-built values."""


class _TextExtractor(HTMLParser):
    _SKIP = frozenset({"script", "style", "head"})
    _BREAK = frozenset({"br", "p", "div", "li", "tr", "h1", "h2", "h3", "h4", "blockquote"})

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self._skip = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in self._SKIP:
            self._skip += 1
        elif tag in self._BREAK:
            self.parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        if tag in self._SKIP and self._skip:
            self._skip -= 1

    def handle_data(self, data: str) -> None:
        if not self._skip:
            self.parts.append(data)


def html_to_text(html: str) -> str:
    parser = _TextExtractor()
    parser.feed(html)
    parser.close()
    lines = [" ".join(line.split()) for line in "".join(parser.parts).splitlines()]
    return "\n".join(line for line in lines if line).strip()


def _addresses(values: Sequence[str]) -> list[tuple[str, str]]:
    return [(name, addr.strip().lower()) for name, addr in getaddresses(list(values)) if addr]


def _declared_charsets(fields: Mapping[str, str]) -> dict[str, str]:
    """Fields whose ``charsets`` entry names a known codec other than UTF-8, mapped to the
    codec's canonical name. Unknown or malformed declarations are ignored (the field keeps
    its UTF-8 reading)."""
    try:
        declared = json.loads(fields.get("charsets") or "{}")
    except ValueError:
        return {}
    if not isinstance(declared, dict):
        return {}
    out: dict[str, str] = {}
    for name, charset in declared.items():
        if not isinstance(name, str) or not isinstance(charset, str) or name not in fields:
            continue
        try:
            codec = codecs.lookup(charset.strip()).name
        except LookupError:
            continue
        if codec not in ("utf-8", "ascii"):
            out[name] = codec
    return out


def decode_declared_charsets(
    body: bytes, content_type: str, fields: Mapping[str, str]
) -> dict[str, str]:
    """Re-decode text fields in the character set Inbound Parse declares for them.

    Inbound Parse forwards each value in the message's own charset and lists it in the
    ``charsets`` JSON field; it does not transcode. A form parser that assumes UTF-8 turns
    an ISO-8859-1 or Windows-1252 body into mojibake (or, on invalid UTF-8, a Latin-1
    reading). For each field declared in another charset, the part's raw bytes are taken
    from ``body`` (the exact bytes received) and decoded with that charset, replacing
    undecodable sequences. Fields declared UTF-8/ASCII, and every field when nothing else
    is declared, are returned unchanged without re-parsing the body.
    """
    wanted = _declared_charsets(fields)
    if not wanted:
        return dict(fields)
    header = b"Content-Type: " + content_type.encode("latin-1", "replace") + b"\r\n\r\n"
    message = BytesParser(policy=http_policy).parsebytes(header + body)
    out = dict(fields)
    if not message.is_multipart():
        return out
    for part in message.iter_parts():
        name = part.get_param("name", header="content-disposition")
        if not isinstance(name, str) or name not in wanted:
            continue
        if part.get_filename() is not None:
            continue  # an attachment, not a text field
        raw = part.get_payload(decode=True)
        if isinstance(raw, bytes):
            out[name] = raw.decode(wanted[name], errors="replace")
    return out


def parse_inbound_email(fields: Mapping[str, str]) -> InboundEmail:
    """Parse the text fields of an Inbound Parse (parsed mode) POST.

    Raises ``InvalidInput`` when the post lacks a usable sender: such a request cannot be
    routed and retrying it will not help.
    """
    raw_headers = fields.get("headers", "")
    headers = HeaderParser(policy=default_policy).parsestr(raw_headers) if raw_headers else None

    def header(name: str) -> str | None:
        if headers is None:
            return None
        value = headers.get(name)
        return str(value).strip() if value else None

    message_id = header("Message-ID")
    if message_id:
        provider_message_id = message_id
    else:
        basis = raw_headers or "\n".join(
            fields.get(k, "") for k in ("from", "to", "subject", "text")
        )
        provider_message_id = "sha256:" + hashlib.sha256(basis.encode()).hexdigest()

    senders = _addresses([fields.get("from", "")]) or _addresses([header("From") or ""])
    envelope: dict[str, Any] = {}
    if fields.get("envelope"):
        try:
            parsed = json.loads(fields["envelope"])
            envelope = parsed if isinstance(parsed, dict) else {}
        except ValueError:
            envelope = {}
    if not senders and isinstance(envelope.get("from"), str):
        senders = _addresses([envelope["from"]])
    if not senders:
        raise InvalidInput("inbound e-mail has no sender address")
    from_name, from_address = senders[0]

    recipients: list[str] = []
    env_to = envelope.get("to")
    if isinstance(env_to, list):
        recipients = [str(a).strip().lower() for a in env_to if isinstance(a, str) and a.strip()]
    if not recipients:
        recipients = [a for _, a in _addresses([fields.get("to", ""), fields.get("cc", "")])]

    text = fields.get("text", "")
    if not text.strip() and fields.get("html"):
        text = html_to_text(fields["html"])
    text = text[:MAX_INBOUND_BODY_CHARS]

    attachments: list[dict[str, str]] = []
    if fields.get("attachment-info"):
        try:
            info = json.loads(fields["attachment-info"])
        except ValueError:
            info = {}
        if isinstance(info, dict):
            for key, meta in sorted(info.items()):
                if isinstance(meta, dict):
                    attachments.append(
                        {
                            "field": str(key),
                            "filename": str(meta.get("filename") or meta.get("name") or ""),
                            "content_type": str(meta.get("type") or ""),
                        }
                    )

    envelope_from = envelope.get("from")
    authentication = SenderAuthentication(
        from_domain=_domain_of(from_address),
        spf=(fields.get("SPF") or fields.get("spf") or "").strip().lower(),
        dkim=parse_dkim_results(fields.get("dkim", "")),
        envelope_from=envelope_from.strip().lower() if isinstance(envelope_from, str) else None,
        sender_ip=(fields.get("sender_ip") or "").strip() or None,
    )

    return InboundEmail(
        provider_message_id=provider_message_id,
        from_address=from_address,
        from_name=from_name,
        recipients=tuple(dict.fromkeys(recipients)),
        subject=fields.get("subject", "") or (header("Subject") or ""),
        text=text,
        in_reply_to=header("In-Reply-To"),
        attachments=tuple(attachments),
        authentication=authentication,
    )
