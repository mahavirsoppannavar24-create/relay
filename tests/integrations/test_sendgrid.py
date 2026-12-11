"""SendGrid Mail Send contract tests and Inbound Parse parsing.

Fixtures follow the documented Mail Send request/response and Inbound Parse field formats
(twilio.com/docs/sendgrid); they are fixtures, not recordings of live traffic.
"""

from __future__ import annotations

import base64
import json
import uuid
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

from relay.domain.enums import OutboxChannel
from relay.domain.errors import (
    CapabilityUnavailable,
    InvalidInput,
    ProviderError,
    SignatureInvalid,
)
from relay.integrations.delivery.protocol import Deliverer, EmailPayload, OutboxItem
from relay.integrations.delivery.sendgrid import (
    SendGridDeliverer,
    decode_declared_charsets,
    domains_aligned,
    html_to_text,
    load_inbound_public_key,
    parse_dkim_results,
    parse_inbound_email,
    verify_inbound_signature,
)

API_KEY = "SG.fixture-key.0123456789abcdef"


def item(**payload: Any) -> OutboxItem:
    fields = {
        "to": "tenant@example.org",
        "subject": "Re: Leaking sink",
        "text": "A plumber is booked.",
    }
    fields.update(payload)
    return OutboxItem(
        id=uuid.uuid4(),
        portfolio_id=uuid.uuid4(),
        idempotency_key="k",
        channel=OutboxChannel.EMAIL,
        recipient=str(fields["to"]),
        payload=EmailPayload(**fields),
        attempts=1,
        created_at=datetime.now(UTC),
    )


def deliverer(handler: Any) -> SendGridDeliverer:
    return SendGridDeliverer(
        api_key=API_KEY,
        from_email="maintenance@example.com",
        transport=httpx.MockTransport(handler),
    )


def test_satisfies_deliverer_protocol() -> None:
    d: Deliverer = deliverer(lambda r: httpx.Response(202))
    assert (d.channel, d.provider, d.idempotent_retries) == (OutboxChannel.EMAIL, "sendgrid", False)


async def test_mail_send_request_shape_and_message_id() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(202, headers={"X-Message-Id": "sg-msg-1"})

    msg = item(reply_to="replies@example.com", in_reply_to="CAF=abc@mail.example.org")
    receipt = await deliverer(handler).deliver(msg)
    [request] = seen
    assert str(request.url) == "https://api.sendgrid.com/v3/mail/send"
    assert request.headers["authorization"] == f"Bearer {API_KEY}"
    assert json.loads(request.content) == {
        "personalizations": [{"to": [{"email": "tenant@example.org"}]}],
        "from": {"email": "maintenance@example.com"},
        "reply_to": {"email": "replies@example.com"},
        "subject": "Re: Leaking sink",
        "content": [{"type": "text/plain", "value": "A plumber is booked."}],
        "custom_args": {"outbox_id": str(msg.id)},
        "headers": {
            "In-Reply-To": "<CAF=abc@mail.example.org>",
            "References": "<CAF=abc@mail.example.org>",
        },
    }
    assert receipt.provider_message_id == "sg-msg-1"


async def test_missing_message_id_header_still_counts_as_accepted() -> None:
    msg = item()
    receipt = await deliverer(lambda r: httpx.Response(202)).deliver(msg)
    assert receipt.provider_message_id == f"outbox:{msg.id}"


async def test_documented_error_body_is_permanent_and_redacted() -> None:
    body = {
        "errors": [
            {
                "message": "The from address does not match a verified Sender Identity.",
                "field": "from",
                "help": None,
            }
        ]
    }
    with pytest.raises(ProviderError) as info:
        await deliverer(lambda r: httpx.Response(403, json=body)).deliver(item())
    assert not info.value.retryable
    assert "from: The from address" in str(info.value)

    leak = {"errors": [{"message": f"bad key {API_KEY}", "field": None}]}
    with pytest.raises(ProviderError) as leaked:
        await deliverer(lambda r: httpx.Response(401, json=leak)).deliver(item())
    assert API_KEY not in str(leaked.value)


async def test_payload_too_large_html_error_is_handled() -> None:
    with pytest.raises(ProviderError) as info:
        await deliverer(lambda r: httpx.Response(413, text="<html>413</html>")).deliver(item())
    assert info.value.status == 413


async def test_ambiguous_timeout() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow", request=request)

    with pytest.raises(ProviderError) as info:
        await deliverer(handler).deliver(item())
    assert info.value.ambiguous


async def test_no_reconciliation_is_reported_as_unavailable() -> None:
    with pytest.raises(CapabilityUnavailable):
        await deliverer(lambda r: httpx.Response(500)).find_previous_delivery(item())


HEADERS = (
    "Received: by mx.sendgrid.net\n"
    "From: Dana Tenant <Dana@Example.org>\n"
    "To: maintenance@inbound.example.com\n"
    "Subject: Re: Leaking sink\n"
    "Message-ID: <CAF=reply-1@mail.example.org>\n"
    "In-Reply-To: <sg-msg-1@example.com>\n"
)


def test_inbound_parse_fields() -> None:
    parsed = parse_inbound_email(
        {
            "headers": HEADERS,
            "from": "Dana Tenant <Dana@Example.org>",
            "to": "maintenance@inbound.example.com",
            "subject": "Re: Leaking sink",
            "text": "Still dripping.\n",
            "envelope": json.dumps(
                {"to": ["Maintenance@Inbound.example.com"], "from": "bounce@example.org"}
            ),
            "attachments": "1",
            "attachment-info": json.dumps(
                {"attachment1": {"filename": "sink.jpg", "type": "image/jpeg"}}
            ),
        }
    )
    assert parsed.provider_message_id == "<CAF=reply-1@mail.example.org>"
    assert (parsed.from_address, parsed.from_name) == ("dana@example.org", "Dana Tenant")
    assert parsed.recipients == ("maintenance@inbound.example.com",)
    assert parsed.in_reply_to == "<sg-msg-1@example.com>"
    assert parsed.text == "Still dripping.\n"
    assert parsed.attachments == (
        {"field": "attachment1", "filename": "sink.jpg", "content_type": "image/jpeg"},
    )


def test_inbound_without_message_id_uses_a_stable_hash() -> None:
    fields = {
        "headers": "From: a@example.org\nSubject: hi\n",
        "from": "a@example.org",
        "to": "m@x.example.com",
        "text": "hi",
    }
    first = parse_inbound_email(fields)
    again = parse_inbound_email(dict(fields))
    assert first.provider_message_id.startswith("sha256:")
    assert first.provider_message_id == again.provider_message_id
    other = parse_inbound_email({**fields, "headers": "From: a@example.org\nSubject: other\n"})
    assert other.provider_message_id != first.provider_message_id


def test_inbound_html_only_and_header_recipients() -> None:
    parsed = parse_inbound_email(
        {
            "from": "a@example.org",
            "to": "One <m@x.example.com>, two@x.example.com",
            "html": "<html><head><style>p{}</style></head>"
            "<body><p>Hello&nbsp;there</p><p>Bye</p></body></html>",
        }
    )
    assert parsed.text == "Hello there\nBye"
    assert parsed.recipients == ("m@x.example.com", "two@x.example.com")


def test_inbound_without_sender_is_rejected() -> None:
    with pytest.raises(InvalidInput):
        parse_inbound_email({"to": "m@x.example.com", "text": "hi"})


def test_html_to_text_drops_scripts() -> None:
    assert html_to_text("<script>alert(1)</script><div>Gas smell</div>") == "Gas smell"


# ------------------------------------------------------------------ sender authentication

# Field formats from the documented default (parsed) payload: ``dkim`` is
# ``{@sendgrid.com : pass}``, ``SPF`` is ``pass``, ``envelope.from`` is the return path.


def tenant_mail(**fields: str) -> dict[str, str]:
    base = {
        "from": "Dana Tenant <dana@example.org>",
        "to": "maintenance@inbound.example.com",
        "text": "YES",
        "sender_ip": "209.85.223.169",
        "envelope": json.dumps(
            {"to": ["maintenance@inbound.example.com"], "from": "dana@example.org"}
        ),
    }
    base.update(fields)
    return base


def test_dkim_results_parse_documented_and_multiple_forms() -> None:
    assert parse_dkim_results("{@sendgrid.com : pass}") == (("sendgrid.com", "pass"),)
    assert parse_dkim_results("{@a.example.org : fail, @mailer.example.net : pass}") == (
        ("a.example.org", "fail"),
        ("mailer.example.net", "pass"),
    )
    assert parse_dkim_results("none") == ()
    assert parse_dkim_results("") == ()


@pytest.mark.parametrize(
    ("fields", "verified", "verdict"),
    [
        # DKIM pass for the From domain.
        ({"dkim": "{@example.org : pass}", "SPF": "softfail"}, True, "pass:dkim"),
        # DKIM by a parent domain of the From domain (relaxed alignment).
        (
            {"from": "dana@mail.example.org", "dkim": "{@example.org : pass}"},
            True,
            "pass:dkim",
        ),
        # SPF pass with an aligned envelope sender, no DKIM.
        ({"SPF": "pass", "dkim": "none"}, True, "pass:spf"),
        # Spoof: the attacker's own server passes SPF and signs DKIM for its own domain,
        # with a forged From header naming the tenant.
        (
            {
                "SPF": "pass",
                "dkim": "{@attacker.example.net : pass}",
                "envelope": json.dumps({"from": "bounce@attacker.example.net"}),
            },
            False,
            "fail:spf=pass;dkim=pass",
        ),
        # DKIM present but failing, SPF fail.
        ({"SPF": "fail", "dkim": "{@example.org : fail}"}, False, "fail:spf=fail;dkim=fail"),
        # No results at all (fields missing).
        ({}, False, "fail:spf=none;dkim=none"),
        # Look-alike domain is not a subdomain.
        (
            {"dkim": "{@evilexample.org : pass}"},
            False,
            "fail:spf=none;dkim=pass",
        ),
    ],
)
def test_sender_is_verified_only_by_aligned_spf_or_dkim(
    fields: dict[str, str], verified: bool, verdict: str
) -> None:
    parsed = parse_inbound_email(tenant_mail(**fields))
    auth = parsed.authentication
    assert auth is not None
    assert auth.from_domain == parsed.from_address.split("@")[1]
    assert auth.verified is verified
    assert auth.verdict == verdict


def test_domain_alignment_rules() -> None:
    assert domains_aligned("example.org", "example.org")
    assert domains_aligned("example.org", "mail.example.org")
    assert domains_aligned("mail.example.org", "example.org")
    assert not domains_aligned("evilexample.org", "example.org")
    assert not domains_aligned("", "example.org")


# ------------------------------------------------------------------ signed Parse webhook


def keypair() -> tuple[ec.EllipticCurvePrivateKey, str]:
    private = ec.generate_private_key(ec.SECP256R1())
    der = private.public_key().public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    return private, base64.b64encode(der).decode()


def sign(private: ec.EllipticCurvePrivateKey, timestamp: str, body: bytes) -> str:
    """The documented construction: ECDSA/SHA-256 over timestamp + raw body, base64 DER."""
    return base64.b64encode(
        private.sign(timestamp.encode() + body, ec.ECDSA(hashes.SHA256()))
    ).decode()


def test_inbound_signature_verification() -> None:
    private, public_b64 = keypair()
    key = load_inbound_public_key(public_b64)
    body = b'--b\r\nContent-Disposition: form-data; name="text"\r\n\r\nYES\r\n--b--\r\n'
    ts = "1800000000"
    good = sign(private, ts, body)
    verify_inbound_signature(key, body=body, signature=good, timestamp=ts, now=1_800_000_010)

    def rejects(**kwargs: Any) -> None:
        args: dict[str, Any] = {
            "body": body,
            "signature": good,
            "timestamp": ts,
            "now": 1_800_000_010.0,
        }
        args.update(kwargs)
        with pytest.raises(SignatureInvalid):
            verify_inbound_signature(key, **args)

    rejects(body=body.replace(b"YES", b"NO!"))
    rejects(timestamp="1800000001")
    rejects(now=1_800_000_000 + 301.0)
    rejects(signature=None)
    rejects(signature="not base64!")
    rejects(signature=sign(keypair()[0], ts, body))
    # PEM is accepted too; other curves and garbage are refused when the key is loaded.
    pem = private.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    verify_inbound_signature(
        load_inbound_public_key(pem.decode()),
        body=body,
        signature=good,
        timestamp=ts,
        now=1_800_000_000,
    )
    other_curve = ec.generate_private_key(ec.SECP384R1()).public_key()
    with pytest.raises(ValueError, match="P-256"):
        load_inbound_public_key(
            base64.b64encode(
                other_curve.public_bytes(
                    serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
                )
            ).decode()
        )
    with pytest.raises(ValueError, match="not a public key"):
        load_inbound_public_key("bm90IGEga2V5")


def _multipart(parts: list[tuple[str, bytes]], boundary: str = "xYzZY") -> tuple[bytes, str]:
    chunks = [
        f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n'.encode()
        + value
        + b"\r\n"
        for name, value in parts
    ]
    return b"".join(chunks) + f"--{boundary}--\r\n".encode(), (
        f"multipart/form-data; boundary={boundary}"
    )


def test_declared_charsets_redecode_only_the_fields_they_name() -> None:
    # Field set and ``charsets`` shape follow the documented parsed-mode sample payload.
    text = "Café radiator ½ broken"
    html = "<p>ok</p>"
    charsets = (
        '{"to":"UTF-8","html":"us-ascii","subject":"UTF-8","from":"UTF-8","text":"iso-8859-1"}'
    )
    body, content_type = _multipart(
        [
            ("text", text.encode("iso-8859-1")),
            ("html", html.encode("ascii")),
            ("subject", "Café".encode()),
            ("charsets", charsets.encode()),
        ]
    )
    # What a UTF-8 form parser hands over: invalid UTF-8 read as Latin-1, the rest as UTF-8.
    parsed = {
        "text": text.encode("iso-8859-1").decode("latin-1"),
        "html": html,
        "subject": "Café",
        "charsets": charsets,
    }
    out = decode_declared_charsets(body, content_type, parsed)
    assert out == {**parsed, "text": text}


def test_undeclared_unknown_or_malformed_charsets_leave_fields_unchanged() -> None:
    body, content_type = _multipart([("text", b"plain")])
    for charsets in (None, "not json", "[]", '{"text":"no-such-codec"}', '{"text":"UTF-8"}'):
        fields = {"text": "plain"} | ({} if charsets is None else {"charsets": charsets})
        assert decode_declared_charsets(body, content_type, fields) == fields


def test_undecodable_bytes_are_replaced_not_raised() -> None:
    body, content_type = _multipart([("text", b"ok \x81\x8d")])
    out = decode_declared_charsets(
        body, content_type, {"text": "?", "charsets": '{"text":"windows-1252"}'}
    )
    assert out["text"].startswith("ok ")
    assert "�" in out["text"]
