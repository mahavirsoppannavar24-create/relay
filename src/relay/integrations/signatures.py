"""Verification of inbound provider signatures (shared by voice and messaging webhooks).

Twilio (https://www.twilio.com/docs/usage/security):
  HMAC-SHA1 over ``url + concat(sorted(name + value))`` keyed with the account auth token (or
  a shared key named in ``X-Twilio-Webhooks-Signature-Settings``), base64, in
  ``X-Twilio-Signature``. The URL is exactly what Twilio requested, query string included,
  fragment excluded. For ``application/json`` bodies Twilio adds ``bodySHA256`` (hex SHA-256
  of the body) to the query string instead of signing form parameters. For Media Streams
  WebSocket handshakes Twilio's documentation advises also trying the URL with a trailing
  slash, so both forms are accepted there.

Telnyx (https://developers.telnyx.com):
  Ed25519 signature (base64, ``telnyx-signature-ed25519``) over
  ``"{telnyx-timestamp}|{payload}"`` where payload is the raw request body for webhooks and
  the stream URL (query string included) for media-stream WebSocket connections. Requests
  older than five minutes are rejected to limit replay.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from urllib.parse import parse_qs, urlsplit, urlunsplit

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from relay.domain.errors import SignatureInvalid

type FormParams = Mapping[str, str | Sequence[str]]

TELNYX_TOLERANCE_S = 300.0


def _signing_string(url: str, params: FormParams | None) -> str:
    out = url
    if params:
        for name in sorted(params):
            raw = params[name]
            values = [raw] if isinstance(raw, str) else list(raw)
            for value in sorted(set(values)):
                out += name + value
    return out


def twilio_signature(secret: str, url: str, params: FormParams | None = None) -> str:
    digest = hmac.new(secret.encode(), _signing_string(url, params).encode(), hashlib.sha1)
    return base64.b64encode(digest.digest()).decode()


def _url_variants(url: str, *, websocket: bool) -> list[str]:
    """The URL as requested plus the port/trailing-slash forms Twilio may have signed."""
    variants = [url]
    parts = urlsplit(url)
    default_port = {"https": 443, "wss": 443, "http": 80, "ws": 80}.get(parts.scheme)
    host = parts.hostname or ""
    if parts.port is None and default_port is not None:
        variants.append(urlunsplit(parts._replace(netloc=f"{host}:{default_port}")))
    elif parts.port is not None and parts.port == default_port:
        variants.append(urlunsplit(parts._replace(netloc=host)))
    if websocket:
        for v in list(variants):
            p = urlsplit(v)
            path = p.path[:-1] if p.path.endswith("/") else p.path + "/"
            variants.append(urlunsplit(p._replace(path=path)))
    return variants


@dataclass(frozen=True, slots=True)
class TwilioSigningSecrets:
    auth_token: str
    shared_keys: Mapping[str, str] = field(default_factory=dict)
    """Shared-key id -> secret, for webhooks configured through the Webhooks configuration
    API (selected by ``X-Twilio-Webhooks-Signature-Settings``)."""


def _secret_for(secrets: TwilioSigningSecrets, settings_header: str | None) -> str:
    if not settings_header:
        return secrets.auth_token
    fields: dict[str, str] = {}
    for item in settings_header.split(","):
        name, _, value = item.strip().partition("=")
        fields[name.strip().lower()] = value.strip()
    algorithm = fields.get("algorithm", "").lower().replace("-", "")
    if algorithm and algorithm not in ("hmacsha1", "sha1"):
        raise SignatureInvalid(f"unsupported Twilio signature algorithm {fields['algorithm']!r}")
    key_id = fields.get("key", "")
    secret = secrets.shared_keys.get(key_id)
    if secret is None:
        raise SignatureInvalid(f"request signed with unknown Twilio shared key {key_id!r}")
    return secret


def verify_twilio(
    secrets: TwilioSigningSecrets,
    *,
    url: str,
    signature: str | None,
    params: FormParams | None = None,
    body: bytes | None = None,
    settings_header: str | None = None,
    websocket: bool = False,
) -> None:
    """Raise ``SignatureInvalid`` unless ``signature`` authenticates the request.

    ``url`` must be the public URL Twilio requested (reconstructed from configuration, not
    from proxy-rewritten request headers). Pass form fields as ``params``; for JSON requests
    pass the raw ``body`` and no params.
    """
    if not signature:
        raise SignatureInvalid("missing X-Twilio-Signature")
    secret = _secret_for(secrets, settings_header)
    query = parse_qs(urlsplit(url).query)
    if "bodySHA256" in query:
        if body is None:
            raise SignatureInvalid("bodySHA256 present but no body supplied")
        expected_hash = hashlib.sha256(body).hexdigest()
        if not hmac.compare_digest(expected_hash, query["bodySHA256"][0]):
            raise SignatureInvalid("request body does not match bodySHA256")
        params = None
    for candidate in _url_variants(url, websocket=websocket):
        if hmac.compare_digest(twilio_signature(secret, candidate, params), signature):
            return
    raise SignatureInvalid("X-Twilio-Signature does not match")


def verify_telnyx(
    public_key_b64: str,
    *,
    signature_b64: str | None,
    timestamp: str | None,
    payload: bytes,
    now: float,
    tolerance_s: float = TELNYX_TOLERANCE_S,
) -> None:
    """Raise ``SignatureInvalid`` unless the Ed25519 signature over ``timestamp|payload``
    verifies with the account public key and the timestamp is fresh."""
    if not signature_b64 or not timestamp:
        raise SignatureInvalid("missing telnyx-signature-ed25519 or telnyx-timestamp")
    try:
        ts = float(timestamp)
    except ValueError:
        raise SignatureInvalid("telnyx-timestamp is not a number") from None
    if abs(now - ts) > tolerance_s:
        raise SignatureInvalid("telnyx-timestamp outside the accepted window")
    try:
        key = Ed25519PublicKey.from_public_bytes(base64.b64decode(public_key_b64, validate=True))
        sig = base64.b64decode(signature_b64, validate=True)
    except (binascii.Error, ValueError):
        raise SignatureInvalid("malformed Telnyx key or signature encoding") from None
    try:
        key.verify(sig, timestamp.encode() + b"|" + payload)
    except InvalidSignature:
        raise SignatureInvalid("telnyx-signature-ed25519 does not verify") from None
