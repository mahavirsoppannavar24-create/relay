"""Twilio SMS deliverer contract tests (httpx.MockTransport) and status-callback handling.

Response fixtures are built from the documented Message resource and error formats
(twilio.com/docs/messaging/api/message-resource, twilio.com/docs/api/errors); they are
fixtures, not recordings of live traffic.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from typing import Any
from urllib.parse import parse_qs

import httpx
import pytest

from relay.domain.enums import OutboxChannel, OutboxStatus
from relay.domain.errors import (
    CapabilityUnavailable,
    ConfigurationError,
    ProviderError,
    ProviderTimeout,
    RateLimited,
)
from relay.integrations.delivery.protocol import Deliverer, OutboxItem, SmsPayload
from relay.integrations.delivery.twilio_sms import (
    TRIAL_PREFIX,
    CallbackResult,
    StatusCallback,
    TwilioSmsDeliverer,
    apply_status_callback,
    sms_wire_body,
)
from relay.storage.db import Database
from tests.integrations.conftest import enqueue_sms, outbox_row

ACCOUNT = "AC" + "0" * 32
TOKEN = "fixture-auth-token-0123456789"
SERVICE = "MG" + "1" * 32
TO = "+15555550100"
NOW = datetime(2026, 12, 10, 15, 0, tzinfo=UTC)

Handler = Callable[[httpx.Request], httpx.Response]


def item(body: str = "Plumber arrives 2-4pm.", *, created: datetime = NOW) -> OutboxItem:
    return OutboxItem(
        id=uuid.uuid4(),
        portfolio_id=uuid.uuid4(),
        idempotency_key="k",
        channel=OutboxChannel.SMS,
        recipient=TO,
        payload=SmsPayload(to=TO, body=body),
        attempts=1,
        created_at=created,
        status_callback_url="https://relay.example.com/webhooks/twilio/sms-status?outbox_id=x",
    )


def message_json(
    *,
    sid: str = "SM" + "a" * 32,
    body: str = "Plumber arrives 2-4pm.",
    status: str = "queued",
    created: datetime = NOW,
    sent: datetime | None = NOW,
    direction: str = "outbound-api",
    to: str = TO,
) -> dict[str, Any]:
    """Fixture shaped like the documented Message resource."""
    return {
        "account_sid": ACCOUNT,
        "api_version": "2010-04-01",
        "body": body,
        "date_created": format_datetime(created),
        "date_sent": format_datetime(sent) if sent else None,
        "date_updated": format_datetime(created),
        "direction": direction,
        "error_code": None,
        "error_message": None,
        "from": "+15555550199",
        "messaging_service_sid": SERVICE,
        "num_media": "0",
        "num_segments": "1",
        "price": None,
        "price_unit": "USD",
        "sid": sid,
        "status": status,
        "subresource_uris": {},
        "to": to,
        "uri": f"/2010-04-01/Accounts/{ACCOUNT}/Messages/{sid}.json",
    }


def error_json(code: int, status: int, message: str) -> dict[str, Any]:
    """Fixture shaped like Twilio's documented REST error body."""
    return {
        "code": code,
        "message": message,
        "more_info": f"https://www.twilio.com/docs/errors/{code}",
        "status": status,
    }


def deliverer(handler: Handler, **kwargs: Any) -> TwilioSmsDeliverer:
    return TwilioSmsDeliverer(
        account_sid=ACCOUNT,
        auth_token=TOKEN,
        messaging_service_sid=SERVICE,
        transport=httpx.MockTransport(handler),
        **kwargs,
    )


def test_satisfies_deliverer_protocol() -> None:
    d: Deliverer = deliverer(lambda r: httpx.Response(500))
    assert (d.channel, d.provider, d.idempotent_retries) == (OutboxChannel.SMS, "twilio", False)


def test_requires_a_sender() -> None:
    with pytest.raises(ConfigurationError):
        TwilioSmsDeliverer(account_sid=ACCOUNT, auth_token=TOKEN)


async def test_send_posts_documented_form_fields() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(201, json=message_json(status="accepted"))

    msg = item()
    receipt = await deliverer(handler).deliver(msg)
    [request] = seen
    assert request.method == "POST"
    assert request.url.path == f"/2010-04-01/Accounts/{ACCOUNT}/Messages.json"
    assert request.headers["content-type"] == "application/x-www-form-urlencoded"
    assert request.headers["authorization"].startswith("Basic ")
    form = {k: v[0] for k, v in parse_qs(request.content.decode()).items()}
    assert form == {
        "To": TO,
        "Body": "Plumber arrives 2-4pm.",
        "SmartEncoded": "false",
        "MessagingServiceSid": SERVICE,
        "StatusCallback": msg.status_callback_url,
    }
    assert receipt.provider_message_id == "SM" + "a" * 32
    assert receipt.status is OutboxStatus.SENT


async def test_explicit_from_number_is_sent() -> None:
    forms: list[dict[str, list[str]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        forms.append(parse_qs(request.content.decode()))
        return httpx.Response(201, json=message_json())

    d = TwilioSmsDeliverer(
        account_sid=ACCOUNT,
        auth_token=TOKEN,
        from_number="+15555550199",
        transport=httpx.MockTransport(handler),
    )
    await d.deliver(item())
    assert forms[0]["From"] == ["+15555550199"]
    assert "MessagingServiceSid" not in forms[0]


@pytest.mark.parametrize(
    ("code", "message"),
    [
        (21211, "The 'To' number +1555 is not a valid phone number."),
        (21610, "Attempt to send to unsubscribed recipient"),
        (21408, "Permission to send an SMS has not been enabled for the region"),
    ],
)
async def test_documented_client_errors_are_permanent(code: int, message: str) -> None:
    d = deliverer(lambda r: httpx.Response(400, json=error_json(code, 400, message)))
    with pytest.raises(ProviderError) as info:
        await d.deliver(item())
    err = info.value
    assert (err.retryable, err.ambiguous, err.status, err.provider_code) == (
        False,
        False,
        400,
        str(code),
    )


async def test_rate_limit_and_server_errors_are_retryable() -> None:
    d = deliverer(
        lambda r: httpx.Response(
            429, json=error_json(20429, 429, "Too Many Requests"), headers={"Retry-After": "3"}
        )
    )
    with pytest.raises(RateLimited) as limited:
        await d.deliver(item())
    assert limited.value.retry_after_s == 3.0

    d = deliverer(lambda r: httpx.Response(503, text="unavailable"))
    with pytest.raises(ProviderError) as unavailable:
        await d.deliver(item())
    assert (unavailable.value.retryable, unavailable.value.ambiguous) == (True, False)

    d = deliverer(lambda r: httpx.Response(504, text="gateway timeout"))
    with pytest.raises(ProviderError) as gateway:
        await d.deliver(item())
    assert (gateway.value.retryable, gateway.value.ambiguous) == (True, True)


async def test_timeout_after_send_is_ambiguous_but_connect_failure_is_not() -> None:
    def read_timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out", request=request)

    with pytest.raises(ProviderTimeout) as timeout:
        await deliverer(read_timeout).deliver(item())
    assert (timeout.value.retryable, timeout.value.ambiguous) == (True, True)

    def refused(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    with pytest.raises(ProviderError) as connect:
        await deliverer(refused).deliver(item())
    assert (connect.value.retryable, connect.value.ambiguous) == (True, False)

    def reset(request: httpx.Request) -> httpx.Response:
        raise httpx.RemoteProtocolError("peer closed connection", request=request)

    with pytest.raises(ProviderError) as dropped:
        await deliverer(reset).deliver(item())
    assert dropped.value.ambiguous


async def test_error_messages_never_contain_credentials_or_recipients() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json=error_json(20003, 401, f"Authenticate {TOKEN}"))

    with pytest.raises(ProviderError) as info:
        await deliverer(handler).deliver(item())
    assert TOKEN not in str(info.value)
    with pytest.raises(ProviderError) as listing:
        await deliverer(handler).find_previous_delivery(item())
    assert TO not in str(listing.value)


async def test_find_previous_delivery_pages_until_match() -> None:
    target = item(created=NOW)
    pages = {
        0: {
            "messages": [
                message_json(
                    sid="SMnewer", body="Something else", created=NOW + timedelta(minutes=3)
                ),
                message_json(
                    sid="SMinbound", direction="inbound", created=NOW + timedelta(minutes=2)
                ),
            ],
            "next_page_uri": f"/2010-04-01/Accounts/{ACCOUNT}/Messages.json"
            "?To=%2B15555550100&PageSize=100&Page=1&PageToken=PA1",
        },
        1: {
            "messages": [
                message_json(sid="SMours", status="delivered", created=NOW + timedelta(seconds=1)),
                message_json(
                    sid="SMold", created=NOW - timedelta(hours=2), sent=NOW - timedelta(hours=2)
                ),
            ],
            "next_page_uri": None,
        },
    }
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        page = int(request.url.params.get("Page", "0"))
        return httpx.Response(200, json=pages[page])

    receipt = await deliverer(handler).find_previous_delivery(target)
    assert receipt is not None
    assert (receipt.provider_message_id, receipt.status) == ("SMours", OutboxStatus.DELIVERED)
    assert requests[0].url.params["To"] == TO
    assert requests[1].url.params["PageToken"] == "PA1"


async def test_find_previous_delivery_accepts_trial_prefix() -> None:
    body = TRIAL_PREFIX + "Plumber arrives 2-4pm."
    page = {"messages": [message_json(sid="SMtrial", body=body)], "next_page_uri": None}
    receipt = await deliverer(lambda r: httpx.Response(200, json=page)).find_previous_delivery(
        item()
    )
    assert receipt is not None
    assert receipt.provider_message_id == "SMtrial"


async def test_absence_needs_a_scan_past_the_cutoff() -> None:
    old = NOW - timedelta(hours=1)
    reached = {
        "messages": [message_json(sid="SMold", created=old, sent=old)],
        "next_page_uri": "/x?Page=1",
    }
    assert (
        await deliverer(lambda r: httpx.Response(200, json=reached)).find_previous_delivery(item())
        is None
    )

    endless = {
        "messages": [message_json(sid="SMother", body="different")],
        "next_page_uri": f"/2010-04-01/Accounts/{ACCOUNT}/Messages.json?Page=1",
    }
    with pytest.raises(ProviderError) as info:
        await deliverer(
            lambda r: httpx.Response(200, json=endless), max_scan_pages=2
        ).find_previous_delivery(item())
    assert info.value.retryable


async def test_queued_messages_without_date_sent_do_not_end_the_scan() -> None:
    old = NOW - timedelta(hours=1)
    pages = {
        0: {
            "messages": [message_json(sid="SMq", body="different", created=old, sent=None)],
            "next_page_uri": f"/2010-04-01/Accounts/{ACCOUNT}/Messages.json?Page=1",
        },
        1: {"messages": [message_json(sid="SMours")], "next_page_uri": None},
    }

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=pages[int(request.url.params.get("Page", "0"))])

    receipt = await deliverer(handler).find_previous_delivery(item())
    assert receipt is not None
    assert receipt.provider_message_id == "SMours"


GENERATED = (
    "We\u2019ve booked the plumber \u2014 they\u2019ll arrive 2\u20134pm\u2026 "
    "Reply \u201cYES\u201d."
)


async def test_unicode_punctuation_is_sent_transliterated_with_smart_encoding_off() -> None:
    forms: list[dict[str, list[str]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        forms.append(parse_qs(request.content.decode()))
        return httpx.Response(201, json=message_json())

    await deliverer(handler).deliver(item(GENERATED))
    assert forms[0]["Body"] == ["We've booked the plumber - they'll arrive 2-4pm... Reply \"YES\"."]
    assert forms[0]["SmartEncoded"] == ["false"]
    # Deterministic: reconciliation recomputes exactly what was sent.
    assert sms_wire_body(GENERATED) == forms[0]["Body"][0]
    # Expansion past the 1,600-character limit falls back to the original text.
    long = "\u2026" * 600
    assert sms_wire_body(long) == long


@pytest.mark.parametrize(
    "stored",
    [
        GENERATED,  # stored verbatim
        "We've booked the plumber - they'll arrive 2-4pm... Reply \"YES\".",  # transliterated
        "We've  booked the plumber - they'll arrive 2-4pm...\nReply \"YES\".",  # whitespace
        TRIAL_PREFIX + "We've booked the plumber - they'll arrive 2-4pm... Reply \"YES\".",
    ],
)
async def test_reconciliation_matches_the_body_twilio_stored(stored: str) -> None:
    """Regression: a delivered message whose stored body differs from the outbox text only by
    Smart Encoding or whitespace must be found, not concluded absent and sent again."""
    page = {"messages": [message_json(sid="SMours", body=stored)], "next_page_uri": None}
    receipt = await deliverer(lambda r: httpx.Response(200, json=page)).find_previous_delivery(
        item(GENERATED)
    )
    assert receipt is not None
    assert receipt.provider_message_id == "SMours"


@pytest.mark.parametrize("redacted", ["", None])
async def test_redacted_candidate_makes_reconciliation_unverifiable(redacted: str | None) -> None:
    """A candidate message without a body (content redaction) is not evidence of absence."""
    old = NOW - timedelta(hours=1)
    candidate = message_json(sid="SMredacted")
    candidate["body"] = redacted
    older = message_json(sid="SMold", created=old, sent=old)
    page = {
        "messages": [message_json(sid="SMother", body="Something else"), candidate, older],
        "next_page_uri": None,
    }
    with pytest.raises(CapabilityUnavailable):
        await deliverer(lambda r: httpx.Response(200, json=page)).find_previous_delivery(item())
    # A bodiless message to someone else, or inbound, does not make it unverifiable.
    other = dict(candidate, to="+15555550111")
    inbound = dict(candidate, direction="inbound")
    clean = {"messages": [other, inbound, older], "next_page_uri": None}
    assert (
        await deliverer(lambda r: httpx.Response(200, json=clean)).find_previous_delivery(item())
        is None
    )


# ------------------------------------------------------------------ status callbacks


@pytest.mark.postgres
async def test_status_callbacks_are_monotonic_and_deduplicated(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    async with db.transaction() as conn:
        await conn.execute(
            "UPDATE outbox SET status = 'sent', provider = 'twilio', provider_message_id = 'SM1' "
            "WHERE id = $1",
            oid,
        )

    async def apply(status: str, sid: str = "SM1", code: str | None = None) -> CallbackResult:
        async with db.transaction() as conn:
            return await apply_status_callback(
                conn, StatusCallback(oid, sid, status, code), now=datetime.now(UTC)
            )

    assert await apply("delivered") is CallbackResult.APPLIED
    assert await apply("delivered") is CallbackResult.DUPLICATE
    assert await apply("sent") is CallbackResult.STALE  # late, out of order
    assert await apply("undelivered", code="30003") is CallbackResult.STALE  # terminal stays
    row = await outbox_row(db, oid)
    assert row["status"] == "delivered"
    assert row["delivered_at"] is not None
    async with db.acquire() as conn:
        keys = await conn.fetch("SELECT event_key FROM inbound_dedupe ORDER BY event_key")
    assert [k["event_key"] for k in keys] == ["SM1:delivered", "SM1:sent", "SM1:undelivered"]


@pytest.mark.postgres
async def test_callback_resolves_unknown_and_failure_notifies(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    async with db.transaction() as conn:
        await conn.execute(
            "UPDATE outbox SET status = 'unknown', unknown_since = now() WHERE id = $1", oid
        )
        result = await apply_status_callback(
            conn, StatusCallback(oid, "SM9", "sent"), now=datetime.now(UTC)
        )
    assert result is CallbackResult.APPLIED
    row = await outbox_row(db, oid)
    assert (row["status"], row["provider_message_id"]) == ("sent", "SM9")
    assert row["unknown_since"] is None

    async with db.transaction() as conn:
        result = await apply_status_callback(
            conn, StatusCallback(oid, "SM9", "failed", "30007"), now=datetime.now(UTC)
        )
    assert result is CallbackResult.APPLIED
    row = await outbox_row(db, oid)
    assert row["status"] == "failed"
    assert "30007" in row["last_error"]


@pytest.mark.postgres
async def test_callback_for_a_second_message_records_duplicate_evidence(
    db: Database, portfolio_id: uuid.UUID
) -> None:
    oid = await enqueue_sms(db, portfolio_id, "k1")
    async with db.transaction() as conn:
        await conn.execute(
            "UPDATE outbox SET status = 'sent', provider = 'twilio', provider_message_id = 'SM1' "
            "WHERE id = $1",
            oid,
        )
        result = await apply_status_callback(
            conn, StatusCallback(oid, "SM2", "delivered"), now=datetime.now(UTC)
        )
        missing = await apply_status_callback(
            conn, StatusCallback(uuid.uuid4(), "SM3", "sent"), now=datetime.now(UTC)
        )
    assert result is CallbackResult.FOREIGN_SID
    assert missing is CallbackResult.UNKNOWN_ROW
    row = await outbox_row(db, oid)
    assert row["status"] == "sent"
    assert row["last_error"].startswith("[duplicate-send]")
