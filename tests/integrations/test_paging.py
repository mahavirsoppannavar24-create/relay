"""Paging targets: signed webhook round trip, PagerDuty Events v2 shape, composite semantics.

PagerDuty fixtures follow the documented Events API v2 request and response codes; they are
fixtures, not recordings of live traffic.
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

from relay.config.settings import PagingSettings
from relay.domain.enums import OutboxChannel, Severity
from relay.domain.errors import CapabilityUnavailable, ProviderError, SignatureInvalid
from relay.domain.ids import derive_key
from relay.integrations.delivery.paging import (
    EVENT_ACTION_DETAIL,
    SIGNATURE_HEADER,
    TIMESTAMP_HEADER,
    CompositePager,
    PagerDutyPager,
    WebhookPager,
    build_pager,
    incident_key,
    sign_relay_webhook,
    verify_relay_webhook,
)
from relay.integrations.delivery.protocol import Deliverer, OutboxItem, PagePayload

SECRET = "paging-fixture-secret"
ROUTING_KEY = "R" * 32
T0 = 1_800_000_000.0
INCIDENT = derive_key("page.incident", "42")


def page_item(
    severity: Severity = Severity.EMERGENCY,
    *,
    contact: str = "facilities-on-call",
    details: dict[str, str] | None = None,
    request_id: str | None = "42",
) -> OutboxItem:
    return OutboxItem(
        id=uuid.uuid4(),
        portfolio_id=uuid.uuid4(),
        idempotency_key="k",
        channel=OutboxChannel.PAGE,
        recipient="on-call",
        payload=PagePayload(
            dedup_key=f"request/42/emergency/{contact}",
            severity=severity,
            summary="Gas smell reported at 12 Elm St unit 3",
            details={"category": "gas"} if details is None else details,
            contact=contact,
            request_id=request_id,
            ack_url="https://relay.example.com/console/requests/42",
        ),
        attempts=1,
        created_at=datetime.now(UTC),
    )


def webhook(handler: Any) -> WebhookPager:
    return WebhookPager(
        url="https://pager.example.net/hooks/relay",
        secret=SECRET,
        transport=httpx.MockTransport(handler),
        wall_clock=lambda: T0,
    )


def pagerduty(handler: Any) -> PagerDutyPager:
    return PagerDutyPager(routing_key=ROUTING_KEY, transport=httpx.MockTransport(handler))


def test_targets_satisfy_deliverer_protocol() -> None:
    targets: list[Deliverer] = [
        webhook(lambda r: httpx.Response(200)),
        pagerduty(lambda r: httpx.Response(202)),
    ]
    targets.append(CompositePager(targets))
    assert all(t.channel is OutboxChannel.PAGE and t.idempotent_retries for t in targets)


async def test_webhook_signature_round_trip() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(204)

    item = page_item()
    receipt = await webhook(handler).deliver(item)
    [request] = seen
    body = request.content
    verify_relay_webhook(
        SECRET,
        body=body,
        timestamp=request.headers[TIMESTAMP_HEADER],
        signature=request.headers[SIGNATURE_HEADER],
        now=T0 + 10,
    )
    document = json.loads(body)
    assert document == {
        "event_action": "trigger",
        "dedup_key": "request/42/emergency/facilities-on-call",
        "incident_key": INCIDENT,
        "severity": "emergency",
        "summary": "Gas smell reported at 12 Elm St unit 3",
        "details": {"category": "gas"},
        "contact": "facilities-on-call",
        "request_id": "42",
        "ack_url": "https://relay.example.com/console/requests/42",
        "sent_at": datetime.fromtimestamp(T0, UTC).isoformat().replace("+00:00", "Z"),
    }
    assert receipt.provider_message_id == "request/42/emergency/facilities-on-call"

    with pytest.raises(SignatureInvalid):
        verify_relay_webhook(
            SECRET,
            body=body.replace(b"Elm", b"Oak"),
            timestamp=request.headers[TIMESTAMP_HEADER],
            signature=request.headers[SIGNATURE_HEADER],
            now=T0,
        )
    with pytest.raises(SignatureInvalid, match="window"):
        verify_relay_webhook(
            SECRET,
            body=body,
            timestamp=request.headers[TIMESTAMP_HEADER],
            signature=request.headers[SIGNATURE_HEADER],
            now=T0 + 301,
        )
    with pytest.raises(SignatureInvalid):
        verify_relay_webhook(
            "other-secret",
            body=body,
            timestamp=request.headers[TIMESTAMP_HEADER],
            signature=request.headers[SIGNATURE_HEADER],
            now=T0,
        )


def test_signature_matches_documented_construction_and_rotation() -> None:
    import hashlib
    import hmac

    body = b'{"dedup_key":"x"}'
    expected = hmac.new(SECRET.encode(), b"1800000000." + body, hashlib.sha256).hexdigest()
    assert sign_relay_webhook(SECRET, "1800000000", body) == f"v1={expected}"
    rotated = f"{sign_relay_webhook('new-secret', '1800000000', body)}, v1={expected}"
    verify_relay_webhook(
        ["old-unused", SECRET], body=body, timestamp="1800000000", signature=rotated, now=T0
    )
    with pytest.raises(SignatureInvalid):
        verify_relay_webhook(SECRET, body=body, timestamp=None, signature=rotated, now=T0)


async def test_webhook_errors_map_to_retry_semantics() -> None:
    with pytest.raises(ProviderError) as server:
        await webhook(lambda r: httpx.Response(500)).deliver(page_item())
    assert server.value.retryable

    def timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow", request=request)

    with pytest.raises(ProviderError) as slow:
        await webhook(timeout).deliver(page_item())
    # Idempotent target: a timeout is retryable and need not be reconciled.
    assert slow.value.retryable
    assert not slow.value.ambiguous


@pytest.mark.parametrize(
    ("severity", "expected"),
    [(Severity.EMERGENCY, "critical"), (Severity.URGENT, "error"), (Severity.ROUTINE, "warning")],
)
async def test_pagerduty_event_shape(severity: Severity, expected: str) -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(
            202,
            json={
                "status": "success",
                "message": "Event processed",
                "dedup_key": INCIDENT,
            },
        )

    receipt = await pagerduty(handler).deliver(page_item(severity))
    [request] = seen
    assert str(request.url) == "https://events.pagerduty.com/v2/enqueue"
    assert json.loads(request.content) == {
        "routing_key": ROUTING_KEY,
        "event_action": "trigger",
        "dedup_key": INCIDENT,
        "payload": {
            "summary": "Gas smell reported at 12 Elm St unit 3",
            "source": "relay",
            "severity": expected,
            "custom_details": {
                "category": "gas",
                "contact": "facilities-on-call",
                "request_id": "42",
            },
        },
        "links": [
            {
                "href": "https://relay.example.com/console/requests/42",
                "text": "Acknowledge in Relay",
            }
        ],
    }
    assert receipt.provider_message_id == INCIDENT


async def test_pagerduty_escalation_steps_share_one_incident() -> None:
    """Every escalation step of one request lands on the same PagerDuty incident instead of
    opening a parallel incident per contact; pages without a request keep their own key."""
    events: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        events.append(json.loads(request.content))
        return httpx.Response(202, json={"status": "success", "dedup_key": "x"})

    pager = pagerduty(handler)
    await pager.deliver(page_item(contact="on-call-primary"))
    await pager.deliver(page_item(contact="on-call-secondary"))
    await pager.deliver(page_item(request_id=None))
    assert [e["dedup_key"] for e in events] == [
        INCIDENT,
        INCIDENT,
        "request/42/emergency/facilities-on-call",
    ]
    assert [e["payload"]["custom_details"]["contact"] for e in events[:2]] == [
        "on-call-primary",
        "on-call-secondary",
    ]
    other = page_item(request_id="43").payload
    assert isinstance(other, PagePayload)
    assert incident_key(other) != INCIDENT


@pytest.mark.parametrize("action", ["acknowledge", "resolve"])
async def test_acknowledge_and_resolve_close_the_incident(action: str) -> None:
    pd_events: list[dict[str, Any]] = []
    hook_documents: list[dict[str, Any]] = []

    def pd_handler(request: httpx.Request) -> httpx.Response:
        pd_events.append(json.loads(request.content))
        return httpx.Response(202, json={"status": "success", "dedup_key": INCIDENT})

    def hook_handler(request: httpx.Request) -> httpx.Response:
        hook_documents.append(json.loads(request.content))
        return httpx.Response(204)

    item = page_item(contact="on-call-secondary", details={EVENT_ACTION_DETAIL: action})
    await pagerduty(pd_handler).deliver(item)
    await webhook(hook_handler).deliver(item)
    # Documented minimal acknowledge/resolve event: routing key, action and dedup key only.
    assert pd_events == [
        {"routing_key": ROUTING_KEY, "event_action": action, "dedup_key": INCIDENT}
    ]
    [document] = hook_documents
    assert (document["event_action"], document["incident_key"]) == (action, INCIDENT)
    assert EVENT_ACTION_DETAIL not in document["details"]


async def test_unknown_event_action_is_a_permanent_failure() -> None:
    item = page_item(details={EVENT_ACTION_DETAIL: "snooze"})
    for target in (
        pagerduty(lambda r: httpx.Response(202)),
        webhook(lambda r: httpx.Response(204)),
    ):
        with pytest.raises(ProviderError) as info:
            await target.deliver(item)
        assert not info.value.retryable
        assert not info.value.ambiguous


async def test_pagerduty_documented_error_codes() -> None:
    bad = {
        "status": "invalid event",
        "message": "Event object is invalid",
        "errors": ["Length of 'routing_key' is incorrect"],
    }
    with pytest.raises(ProviderError) as invalid:
        await pagerduty(lambda r: httpx.Response(400, json=bad)).deliver(page_item())
    assert not invalid.value.retryable
    assert ROUTING_KEY not in str(invalid.value)
    with pytest.raises(ProviderError) as throttled:
        await pagerduty(lambda r: httpx.Response(429)).deliver(page_item())
    assert throttled.value.retryable


async def test_composite_requires_every_target() -> None:
    hits: dict[str, int] = {"webhook": 0, "pd": 0}

    def ok_webhook(request: httpx.Request) -> httpx.Response:
        hits["webhook"] += 1
        return httpx.Response(200)

    def pd_down(request: httpx.Request) -> httpx.Response:
        hits["pd"] += 1
        return httpx.Response(503)

    composite = CompositePager([webhook(ok_webhook), pagerduty(pd_down)])
    with pytest.raises(ProviderError) as info:
        await composite.deliver(page_item())
    assert info.value.retryable
    assert "accepted: paging_webhook" in str(info.value)
    assert hits == {"webhook": 1, "pd": 1}

    rejecting = CompositePager(
        [webhook(ok_webhook), pagerduty(lambda r: httpx.Response(400, json={}))]
    )
    with pytest.raises(ProviderError) as rejected:
        await rejecting.deliver(page_item())
    assert not rejected.value.retryable

    ok = CompositePager([webhook(ok_webhook), pagerduty(lambda r: httpx.Response(202, json={}))])
    receipt = await ok.deliver(page_item())
    assert (receipt.provider, receipt.provider_message_id) == (
        "paging_webhook+pagerduty",
        "request/42/emergency/facilities-on-call",
    )


def test_build_pager_from_configuration() -> None:
    with pytest.raises(CapabilityUnavailable):
        build_pager(PagingSettings())
    only_pd = build_pager(PagingSettings(pagerduty_routing_key=SecretStr(ROUTING_KEY)))
    assert only_pd.provider == "pagerduty"
    both = build_pager(
        PagingSettings(
            webhook_url="https://pager.example.net/hooks/relay",
            webhook_secret=SecretStr(SECRET),
            pagerduty_routing_key=SecretStr(ROUTING_KEY),
        )
    )
    assert isinstance(both, CompositePager)
    with pytest.raises(ValueError, match="https"):
        WebhookPager(url="http://pager.example.net", secret=SECRET)
