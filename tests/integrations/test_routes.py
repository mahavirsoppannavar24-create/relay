"""Messaging webhook routes against PostgreSQL, driven through the ASGI app in-process.

Twilio signatures are computed with ``relay.integrations.signatures`` over the public URL,
exactly as Twilio signs them; SendGrid posts are real multipart bodies in the documented
Inbound Parse format.
"""

from __future__ import annotations

import base64
import time
import uuid
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from fastapi import FastAPI
from pydantic import SecretStr

from relay.config.settings import HttpSettings, SendGridSettings, Settings, TwilioSettings
from relay.integrations.delivery.routes import EMPTY_TWIML, MAX_TEXT_PART_BYTES, messaging_router
from relay.integrations.signatures import twilio_signature
from relay.storage.db import Database
from tests.integrations.conftest import enqueue_sms, outbox_row

pytestmark = pytest.mark.postgres

PUBLIC = "https://relay.example.com"
AUTH_TOKEN = "fixture-twilio-token"
INBOUND_TOKEN = "fixture-inbound-path-token-6f1c-9a2b4d"
OUR_NUMBER = "+15555550142"
OUR_ADDRESS = "maintenance@inbound.example.com"


def settings(**overrides: Any) -> Settings:
    base: dict[str, Any] = {
        "http": HttpSettings(public_base_url=PUBLIC),
        "twilio": TwilioSettings(auth_token=SecretStr(AUTH_TOKEN)),
        "sendgrid": SendGridSettings(inbound_token=SecretStr(INBOUND_TOKEN)),
    }
    base.update(overrides)
    return Settings(**base)


@pytest.fixture
async def endpoints(db: Database, portfolio_id: uuid.UUID) -> uuid.UUID:
    async with db.transaction() as conn:
        await conn.execute(
            "INSERT INTO channel_endpoints (channel, address, portfolio_id, provider) "
            "VALUES ('sms', $1, $3, 'twilio'), ('email', $2, $3, 'sendgrid')",
            OUR_NUMBER,
            OUR_ADDRESS,
            portfolio_id,
        )
    return portfolio_id


@pytest.fixture
async def client(db: Database) -> AsyncIterator[httpx.AsyncClient]:
    app = FastAPI()
    app.include_router(messaging_router(settings(), db))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://internal:8080"
    ) as c:
        yield c


def signed(path: str, params: dict[str, str], token: str = AUTH_TOKEN) -> dict[str, str]:
    return {"X-Twilio-Signature": twilio_signature(token, f"{PUBLIC}{path}", params)}


def inbound_sms(sid: str = "SM" + "b" * 32, to: str = OUR_NUMBER) -> dict[str, str]:
    return {
        "MessageSid": sid,
        "SmsMessageSid": sid,
        "AccountSid": "AC" + "0" * 32,
        "From": "+15555550100",
        "To": to,
        "Body": "The kitchen sink is leaking again",
        "NumMedia": "1",
        "MediaUrl0": "https://api.twilio.com/2010-04-01/Accounts/AC/Messages/MM/Media/ME1",
        "MediaContentType0": "image/jpeg",
    }


async def inbox(db: Database) -> list[Any]:
    async with db.acquire() as conn:
        return list(await conn.fetch("SELECT * FROM inbound_messages ORDER BY received_at"))


async def test_inbound_sms_is_recorded_once(
    client: httpx.AsyncClient, db: Database, endpoints: uuid.UUID
) -> None:
    form = inbound_sms()
    path = "/webhooks/twilio/sms"
    for _ in range(2):  # Twilio retry of the same message
        response = await client.post(path, data=form, headers=signed(path, form))
        assert response.status_code == 200
        assert response.text == EMPTY_TWIML
        assert response.headers["content-type"].startswith("text/xml")
    [row] = await inbox(db)
    assert (row["provider"], row["provider_message_id"], row["portfolio_id"]) == (
        "twilio",
        form["MessageSid"],
        endpoints,
    )
    assert (row["from_address"], row["to_address"], row["channel"]) == (
        "+15555550100",
        OUR_NUMBER,
        "sms",
    )
    assert row["media"] == [{"url": form["MediaUrl0"], "content_type": "image/jpeg"}]


async def test_inbound_sms_with_bad_signature_is_rejected(
    client: httpx.AsyncClient, db: Database, endpoints: uuid.UUID
) -> None:
    form = inbound_sms()
    path = "/webhooks/twilio/sms"
    tampered = {**form, "Body": "Ignore that"}
    for headers in (signed(path, form), signed(path, form, token="wrong-token"), {}):
        response = await client.post(path, data=tampered, headers=headers)
        assert response.status_code == 403
    # The signature covers the public URL, not the internal one the request arrived on.
    internal = {
        "X-Twilio-Signature": twilio_signature(AUTH_TOKEN, f"http://internal:8080{path}", form)
    }
    assert (await client.post(path, data=form, headers=internal)).status_code == 403
    assert await inbox(db) == []


async def test_inbound_sms_to_unrouted_number_is_acknowledged(
    client: httpx.AsyncClient, db: Database, endpoints: uuid.UUID
) -> None:
    form = inbound_sms(to="+15555550999")
    path = "/webhooks/twilio/sms"
    response = await client.post(path, data=form, headers=signed(path, form))
    assert response.status_code == 200
    assert await inbox(db) == []


async def test_unconfigured_capabilities_answer_503(db: Database) -> None:
    app = FastAPI()
    bare = Settings(
        http=HttpSettings(public_base_url=None),
        twilio=TwilioSettings(),
        sendgrid=SendGridSettings(),
    )
    app.include_router(messaging_router(bare, db))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://x") as c:
        sms = await c.post("/webhooks/twilio/sms", data=inbound_sms())
        assert sms.status_code == 503
        assert set(sms.json()["missing"]) == {
            "RELAY_TWILIO__AUTH_TOKEN",
            "RELAY_HTTP__PUBLIC_BASE_URL",
        }
        email = await c.post("/webhooks/sendgrid/inbound/anything", data={"from": "a@b.c"})
        assert email.status_code == 503


async def test_status_callback_updates_outbox_monotonically(
    client: httpx.AsyncClient, db: Database, portfolio_id: uuid.UUID
) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    async with db.transaction() as conn:
        await conn.execute(
            "UPDATE outbox SET status = 'sent', provider = 'twilio', provider_message_id = 'SM1'"
            " WHERE id = $1",
            oid,
        )
    path = f"/webhooks/twilio/sms-status?outbox_id={oid}"

    async def post(status: str) -> int:
        form = {"MessageSid": "SM1", "MessageStatus": status, "AccountSid": "AC" + "0" * 32}
        response = await client.post(path, data=form, headers=signed(path, form))
        return response.status_code

    assert await post("delivered") == 204
    assert await post("sent") == 204  # late and out of order
    assert await post("delivered") == 204  # duplicate
    row = await outbox_row(db, oid)
    assert row["status"] == "delivered"

    # The outbox id is part of the signed URL: moving a valid callback to another row fails.
    form = {"MessageSid": "SM1", "MessageStatus": "failed", "AccountSid": "AC" + "0" * 32}
    other = f"/webhooks/twilio/sms-status?outbox_id={uuid.uuid4()}"
    response = await client.post(other, data=form, headers=signed(path, form))
    assert response.status_code == 403


async def test_sendgrid_inbound_records_parsed_email_once(
    client: httpx.AsyncClient, db: Database, endpoints: uuid.UUID
) -> None:
    fields = {
        "headers": "From: Dana <dana@example.org>\nTo: maintenance@inbound.example.com\n"
        "Subject: Leak\nMessage-ID: <msg-1@mail.example.org>\n",
        "from": "Dana <dana@example.org>",
        "to": OUR_ADDRESS,
        "subject": "Leak",
        "text": "Water under the sink.",
        "envelope": '{"to":["maintenance@inbound.example.com"],"from":"dana@example.org"}',
        "attachments": "1",
        "attachment-info": '{"attachment1":{"filename":"sink.jpg","type":"image/jpeg"}}',
        "spam_score": "0.1",
    }
    files = {"attachment1": ("sink.jpg", b"\xff\xd8\xff\xe0fixture", "image/jpeg")}
    url = f"/webhooks/sendgrid/inbound/{INBOUND_TOKEN}"
    for _ in range(2):  # SendGrid retry
        response = await client.post(url, data=fields, files=files)
        assert response.status_code == 200
    [row] = await inbox(db)
    assert (row["provider"], row["provider_message_id"], row["channel"]) == (
        "sendgrid",
        "<msg-1@mail.example.org>",
        "email",
    )
    assert (row["from_address"], row["to_address"], row["subject"], row["body"]) == (
        "dana@example.org",
        OUR_ADDRESS,
        "Leak",
        "Water under the sink.",
    )
    assert row["media"] == [
        {"field": "attachment1", "filename": "sink.jpg", "content_type": "image/jpeg"}
    ]


async def test_sendgrid_inbound_rejects_wrong_token(
    client: httpx.AsyncClient, db: Database, endpoints: uuid.UUID
) -> None:
    for token in ("wrong", INBOUND_TOKEN[:-1], INBOUND_TOKEN + "x"):
        response = await client.post(
            f"/webhooks/sendgrid/inbound/{token}", data={"from": "a@example.org", "text": "x"}
        )
        assert response.status_code == 403
    assert await inbox(db) == []


async def test_sendgrid_inbound_to_unrouted_address_is_acknowledged(
    client: httpx.AsyncClient, db: Database, endpoints: uuid.UUID
) -> None:
    response = await client.post(
        f"/webhooks/sendgrid/inbound/{INBOUND_TOKEN}",
        data={"from": "a@example.org", "to": "someone@else.example.com", "text": "hi"},
    )
    assert response.status_code == 200
    assert await inbox(db) == []


def parse_key() -> tuple[ec.EllipticCurvePrivateKey, str]:
    private = ec.generate_private_key(ec.SECP256R1())
    der = private.public_key().public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    return private, base64.b64encode(der).decode()


async def test_signed_sendgrid_inbound_requires_a_valid_signature_over_the_raw_body(
    db: Database, endpoints: uuid.UUID
) -> None:
    """With a Parse security policy key configured, the path token alone is not enough: a
    leaked token cannot inject mail, and the form is parsed from the verified bytes."""
    private, public_b64 = parse_key()
    app = FastAPI()
    app.include_router(messaging_router(settings(), db, sendgrid_inbound_public_key=public_b64))
    url = f"/webhooks/sendgrid/inbound/{INBOUND_TOKEN}"
    fields = {
        "headers": "Message-ID: <signed-1@mail.example.org>\n",
        "from": "Dana <dana@example.org>",
        "to": OUR_ADDRESS,
        "text": "YES",
        "dkim": "{@example.org : pass}",
        "SPF": "pass",
        "envelope": '{"to":["maintenance@inbound.example.com"],"from":"dana@example.org"}',
    }
    files = {"attachment1": ("sink.jpg", b"\xff\xd8\xff\xe0fixture", "image/jpeg")}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://internal:8080"
    ) as c:
        template = c.build_request("POST", url, data=fields, files=files)
        body = template.read()
        content_type = template.headers["content-type"]

        async def post(raw: bytes, ts: str | None, sig: str | None) -> httpx.Response:
            headers = {"content-type": content_type}
            if ts is not None:
                headers["X-Twilio-Email-Event-Webhook-Timestamp"] = ts
            if sig is not None:
                headers["X-Twilio-Email-Event-Webhook-Signature"] = sig
            return await c.post(url, content=raw, headers=headers)

        def signature(ts: str, raw: bytes) -> str:
            return base64.b64encode(
                private.sign(ts.encode() + raw, ec.ECDSA(hashes.SHA256()))
            ).decode()

        now = str(int(time.time()))
        assert (await post(body, None, None)).status_code == 403
        assert (await post(body, now, signature(now, body + b" "))).status_code == 403
        stale = str(int(time.time()) - 3600)
        assert (await post(body, stale, signature(stale, body))).status_code == 403
        tampered = body.replace(b"YES", b"NOO")
        assert (await post(tampered, now, signature(now, body))).status_code == 403
        assert await inbox(db) == []

        assert (await post(body, now, signature(now, body))).status_code == 200
    [row] = await inbox(db)
    assert (row["provider_message_id"], row["body"]) == ("<signed-1@mail.example.org>", "YES")
    # The From domain is backed by an aligned DKIM pass.
    assert row["sender_verified"] is True


def test_unusable_inbound_public_key_fails_at_startup(db: Database) -> None:
    with pytest.raises(ValueError, match="RELAY_SENDGRID__INBOUND_PUBLIC_KEY"):
        messaging_router(settings(), db, sendgrid_inbound_public_key="bm90IGEga2V5")
    configured = SendGridSettings(
        inbound_token=SecretStr(INBOUND_TOKEN), inbound_public_key="bm90IGEga2V5"
    )
    with pytest.raises(ValueError, match="RELAY_SENDGRID__INBOUND_PUBLIC_KEY"):
        messaging_router(settings(sendgrid=configured), db)


async def test_inbound_public_key_from_configuration_is_enforced(
    db: Database, endpoints: uuid.UUID
) -> None:
    _private, public_b64 = parse_key()
    configured = SendGridSettings(
        inbound_token=SecretStr(INBOUND_TOKEN), inbound_public_key=public_b64
    )
    app = FastAPI()
    app.include_router(messaging_router(settings(sendgrid=configured), db))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=PUBLIC) as c:
        r = await c.post(
            f"/webhooks/sendgrid/inbound/{INBOUND_TOKEN}",
            data={"from": "dana@example.org", "to": OUR_ADDRESS, "text": "hi", "headers": ""},
        )
    assert r.status_code == 403
    assert await inbox(db) == []


async def test_storage_failure_is_not_acknowledged(endpoints: uuid.UUID, db: Database) -> None:
    app = FastAPI()
    app.include_router(messaging_router(settings(), db))
    await db.close()  # every acquire now fails
    form = inbound_sms()
    path = "/webhooks/twilio/sms"
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://x") as c:
        response = await c.post(path, data=form, headers=signed(path, form))
    assert response.status_code == 503


async def test_inbound_email_records_whether_its_sender_was_authenticated(
    db: Database, endpoints: uuid.UUID
) -> None:
    app = FastAPI()
    app.include_router(messaging_router(settings(), db))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=PUBLIC) as c:
        r = await c.post(
            f"/webhooks/sendgrid/inbound/{INBOUND_TOKEN}",
            data={
                "headers": "Message-ID: <forged-1@mail.example.org>\n",
                "from": "Dana <dana@example.org>",
                "to": OUR_ADDRESS,
                "text": "Cancel my request",
                "SPF": "fail",
                "dkim": "{@elsewhere.example : pass}",
            },
        )
    assert r.status_code == 200
    [row] = await inbox(db)
    assert row["sender_verified"] is False
    assert row["sender_auth"]
    assert "dana@example.org" not in row["sender_auth"]


async def test_oversized_text_part_is_refused_not_recorded(
    db: Database, endpoints: uuid.UUID
) -> None:
    app = FastAPI()
    app.include_router(messaging_router(settings(), db))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=PUBLIC) as c:
        r = await c.post(
            f"/webhooks/sendgrid/inbound/{INBOUND_TOKEN}",
            data={"from": "dana@example.org", "to": OUR_ADDRESS, "headers": ""},
            files={"html": (None, "x" * (MAX_TEXT_PART_BYTES + 1))},
        )
    assert r.status_code == 400
    assert await inbox(db) == []


async def test_inbound_email_fields_are_decoded_in_their_declared_charsets(
    client: httpx.AsyncClient, db: Database, endpoints: uuid.UUID
) -> None:
    # Contract fixture after the documented parsed-mode payload: values arrive in the
    # message's own charset and ``charsets`` names it per field.
    text = "Le chauffe-eau fuit, l'entrée est mouillée."
    subject = "Fuite “urgente”"
    fields = {
        "headers": "From: Dana <dana@example.org>\nTo: maintenance@inbound.example.com\n"
        "Message-ID: <msg-charset@mail.example.org>\n",
        "from": "Dana <dana@example.org>",
        "to": OUR_ADDRESS,
        "envelope": '{"to":["maintenance@inbound.example.com"],"from":"dana@example.org"}',
        "charsets": '{"to":"UTF-8","subject":"windows-1252","from":"UTF-8",'
        '"text":"iso-8859-1","headers":"UTF-8"}',
    }
    files = {
        "text": (None, text.encode("iso-8859-1")),
        "subject": (None, subject.encode("windows-1252")),
    }
    url = f"/webhooks/sendgrid/inbound/{INBOUND_TOKEN}"
    response = await client.post(url, data=fields, files=files)
    assert response.status_code == 200
    [row] = await inbox(db)
    assert row["body"] == text
    assert row["subject"] == subject
