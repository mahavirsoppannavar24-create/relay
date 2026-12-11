from __future__ import annotations

import base64
import hashlib

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from relay.domain.errors import SignatureInvalid
from relay.integrations.signatures import (
    TwilioSigningSecrets,
    twilio_signature,
    verify_telnyx,
    verify_twilio,
)

# Worked example from Twilio's webhook security documentation.
DOC_TOKEN = "12345"
DOC_URL = "https://example.com/myapp.php?foo=1&bar=2"
DOC_PARAMS = {
    "Digits": "1234",
    "To": "+18005551212",
    "From": "+14158675310",
    "Caller": "+14158675310",
    "CallSid": "CA1234567890ABCDE",
}
DOC_SIGNATURE = "L/OH5YylLD5NRKLltdqwSvS0BnU="


def test_twilio_documented_example() -> None:
    assert twilio_signature(DOC_TOKEN, DOC_URL, DOC_PARAMS) == DOC_SIGNATURE
    verify_twilio(
        TwilioSigningSecrets(DOC_TOKEN), url=DOC_URL, signature=DOC_SIGNATURE, params=DOC_PARAMS
    )


def test_twilio_rejects_tampering() -> None:
    secrets = TwilioSigningSecrets(DOC_TOKEN)
    with pytest.raises(SignatureInvalid):
        verify_twilio(
            secrets, url=DOC_URL, signature=DOC_SIGNATURE, params={**DOC_PARAMS, "Digits": "9"}
        )
    with pytest.raises(SignatureInvalid):
        verify_twilio(
            TwilioSigningSecrets("other"), url=DOC_URL, signature=DOC_SIGNATURE, params=DOC_PARAMS
        )
    with pytest.raises(SignatureInvalid, match="missing"):
        verify_twilio(secrets, url=DOC_URL, signature=None, params=DOC_PARAMS)


def test_twilio_port_variants_are_accepted() -> None:
    url = "https://example.com/voice/inbound"
    sig = twilio_signature(DOC_TOKEN, "https://example.com:443/voice/inbound", DOC_PARAMS)
    verify_twilio(TwilioSigningSecrets(DOC_TOKEN), url=url, signature=sig, params=DOC_PARAMS)


def test_twilio_json_body_hash() -> None:
    body = b'{"hello":"world"}'
    digest = hashlib.sha256(body).hexdigest()
    url = f"https://example.com/hook?bodySHA256={digest}"
    sig = twilio_signature(DOC_TOKEN, url)
    secrets = TwilioSigningSecrets(DOC_TOKEN)
    verify_twilio(secrets, url=url, signature=sig, body=body)
    with pytest.raises(SignatureInvalid, match="bodySHA256"):
        verify_twilio(secrets, url=url, signature=sig, body=b'{"hello":"mallory"}')


def _telnyx_keypair() -> tuple[Ed25519PrivateKey, str]:
    key = Ed25519PrivateKey.generate()
    public = key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    return key, base64.b64encode(public).decode()


def test_telnyx_signature_roundtrip_and_freshness() -> None:
    key, public_b64 = _telnyx_keypair()
    payload = b'{"data":{"event_type":"call.initiated"}}'
    timestamp = "1700000000"
    signature = base64.b64encode(key.sign(timestamp.encode() + b"|" + payload)).decode()

    verify_telnyx(
        public_b64, signature_b64=signature, timestamp=timestamp, payload=payload, now=1700000100.0
    )
    with pytest.raises(SignatureInvalid, match="window"):
        verify_telnyx(
            public_b64,
            signature_b64=signature,
            timestamp=timestamp,
            payload=payload,
            now=1700000000.0 + 301,
        )
    with pytest.raises(SignatureInvalid, match="does not verify"):
        verify_telnyx(
            public_b64,
            signature_b64=signature,
            timestamp=timestamp,
            payload=payload + b" ",
            now=1700000000.0,
        )
    _, other_public = _telnyx_keypair()
    with pytest.raises(SignatureInvalid, match="does not verify"):
        verify_telnyx(
            other_public,
            signature_b64=signature,
            timestamp=timestamp,
            payload=payload,
            now=1700000000.0,
        )
    with pytest.raises(SignatureInvalid, match="missing"):
        verify_telnyx(
            public_b64, signature_b64=None, timestamp=timestamp, payload=payload, now=1700000000.0
        )
