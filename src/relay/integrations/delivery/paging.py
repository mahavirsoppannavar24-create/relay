"""On-call paging: a signed generic webhook and PagerDuty Events API v2.

Both targets are idempotent on their incident key (PagerDuty applies a trigger with the key
of an open alert to that alert; webhook receivers are required to do the same), so an
ambiguous page is simply re-sent. That matters: a page that might not have arrived must
never wait for reconciliation.

Event actions. A page is a ``trigger`` unless its producer sets
``details["event_action"]`` (``EVENT_ACTION_DETAIL``) to ``acknowledge`` or ``resolve``;
those close the loop with the paging system when Relay's emergency is acknowledged or the
request ends, so the paging system stops escalating on its own. The key is consumed by the
pagers and not forwarded as a detail.

Signed webhook (Relay's own scheme, verified by ``verify_relay_webhook``)::

    POST <RELAY_PAGING__WEBHOOK_URL>
    Content-Type: application/json
    X-Relay-Timestamp: <unix seconds>
    X-Relay-Signature: v1=<hex HMAC-SHA256(secret, timestamp + "." + raw body)>

    {"event_action", "dedup_key", "incident_key", "severity", "summary", "details",
     "contact", "request_id", "ack_url", "sent_at"}

``dedup_key`` identifies one page to one contact (an escalation step); ``incident_key``
groups every page about the same incident (one per maintenance request, see
``incident_key``), so a receiver can acknowledge or resolve all steps together.
The timestamp is inside the MAC and receivers reject requests outside a tolerance window,
which bounds replay. Several ``v1=`` values may be sent comma-separated during secret
rotation; a receiver accepts the request if any of them verifies.

PagerDuty Events API v2 (https://developer.pagerduty.com, "Send an Alert Event"):
``POST https://events.pagerduty.com/v2/enqueue`` with ``routing_key``, ``event_action``
(``trigger`` / ``acknowledge`` / ``resolve``), ``dedup_key`` (<= 255 chars) and, for
triggers, ``payload`` {``summary`` (<= 1024 chars), ``source``, ``severity`` in
critical/error/warning/info, ``custom_details``}; ``202`` accepted, ``400`` invalid (do not
retry), ``429`` and ``5xx`` retry later.

An Events API v2 event has no addressee: the routing key selects one service and the
service's own escalation policy decides whom to notify. Relay's per-contact escalation
steps therefore cannot select a PagerDuty responder. The PagerDuty target sends every page
about one request under one ``dedup_key`` (the incident key): the first step opens the
incident, later steps are deduplicated into it instead of opening parallel incidents, and
escalation inside PagerDuty follows the service's escalation policy, which replaces
Relay's chain for that target. A trigger after the incident was resolved opens a new one --
intended: a new emergency on the same request after resolution must page again.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import time
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import Any

import httpx

from relay.config.settings import PagingSettings
from relay.domain.enums import OutboxChannel, Severity
from relay.domain.errors import CapabilityUnavailable, ProviderError, SignatureInvalid
from relay.domain.ids import derive_key
from relay.integrations.delivery.protocol import Deliverer, DeliveryReceipt, OutboxItem, PagePayload
from relay.integrations.httpclient import HttpTimeouts, ProviderHttp, create_client

SIGNATURE_HEADER = "X-Relay-Signature"
TIMESTAMP_HEADER = "X-Relay-Timestamp"
SIGNATURE_TOLERANCE_S = 300.0
PAGERDUTY_EVENTS_URL = "https://events.pagerduty.com/v2/enqueue"

_PD_SEVERITY = {
    Severity.EMERGENCY: "critical",
    Severity.URGENT: "error",
    Severity.ROUTINE: "warning",
}


EVENT_ACTION_DETAIL = "event_action"
EVENT_ACTIONS = ("trigger", "acknowledge", "resolve")


def _page(item: OutboxItem, provider: str) -> PagePayload:
    if not isinstance(item.payload, PagePayload):
        raise ProviderError(provider, f"outbox item {item.id} is not a page payload")
    return item.payload


def event_action(page: PagePayload, provider: str) -> str:
    action = page.details.get(EVENT_ACTION_DETAIL, "trigger").strip().lower()
    if action not in EVENT_ACTIONS:
        # Permanent: re-sending an unknown action cannot succeed.
        raise ProviderError(provider, f"unsupported page event_action {action!r}")
    return action


def incident_key(page: PagePayload) -> str:
    """The key under which a paging system groups pages: one incident per maintenance
    request (every escalation step and every action for it), else the page's own key."""
    if page.request_id:
        return derive_key("page.incident", page.request_id)
    return page.dedup_key


def _forwarded_details(page: PagePayload) -> dict[str, str]:
    return {k: v for k, v in page.details.items() if k != EVENT_ACTION_DETAIL}


def sign_relay_webhook(secret: str, timestamp: str, body: bytes) -> str:
    mac = hmac.new(secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256)
    return f"v1={mac.hexdigest()}"


def verify_relay_webhook(
    secrets: str | Sequence[str],
    *,
    body: bytes,
    timestamp: str | None,
    signature: str | None,
    now: float | None = None,
    tolerance_s: float = SIGNATURE_TOLERANCE_S,
) -> None:
    """For receivers of Relay pages: raise ``SignatureInvalid`` unless the request is
    authentic and fresh. Pass the raw request body exactly as received."""
    if not timestamp or not signature:
        raise SignatureInvalid(f"missing {TIMESTAMP_HEADER} or {SIGNATURE_HEADER}")
    try:
        ts = int(timestamp)
    except ValueError:
        raise SignatureInvalid(f"{TIMESTAMP_HEADER} is not an integer") from None
    current = time.time() if now is None else now
    if abs(current - ts) > tolerance_s:
        raise SignatureInvalid(f"{TIMESTAMP_HEADER} outside the accepted window")
    candidates = [s.strip() for s in signature.split(",") if s.strip().startswith("v1=")]
    keys = [secrets] if isinstance(secrets, str) else list(secrets)
    for key in keys:
        expected = sign_relay_webhook(key, timestamp, body)
        if any(hmac.compare_digest(expected, c) for c in candidates):
            return
    raise SignatureInvalid(f"{SIGNATURE_HEADER} does not match")


class WebhookPager:
    """Pages by POSTing a signed JSON document to a configured receiver."""

    def __init__(
        self,
        *,
        url: str,
        secret: str,
        timeouts: HttpTimeouts | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        if not url.startswith("https://"):
            raise ValueError("paging webhook URL must be https")
        self._url = url
        self._secret = secret
        self._now = wall_clock
        client = create_client(timeouts=timeouts or HttpTimeouts(read=10.0), transport=transport)
        self._http = ProviderHttp("paging_webhook", client, secrets=[secret])

    @property
    def channel(self) -> OutboxChannel:
        return OutboxChannel.PAGE

    @property
    def provider(self) -> str:
        return "paging_webhook"

    @property
    def idempotent_retries(self) -> bool:
        return True

    async def aclose(self) -> None:
        await self._http.client.aclose()

    def build_request(self, item: OutboxItem) -> tuple[bytes, dict[str, str]]:
        page = _page(item, self.provider)
        now = self._now()
        document = {
            "event_action": event_action(page, self.provider),
            "dedup_key": page.dedup_key,
            "incident_key": incident_key(page),
            "severity": page.severity.value,
            "summary": page.summary,
            "details": _forwarded_details(page),
            "contact": page.contact,
            "request_id": page.request_id,
            "ack_url": page.ack_url,
            "sent_at": datetime.fromtimestamp(now, UTC).isoformat().replace("+00:00", "Z"),
        }
        body = json.dumps(document, separators=(",", ":"), sort_keys=True).encode()
        timestamp = str(int(now))
        headers = {
            "Content-Type": "application/json",
            TIMESTAMP_HEADER: timestamp,
            SIGNATURE_HEADER: sign_relay_webhook(self._secret, timestamp, body),
        }
        return body, headers

    async def deliver(self, item: OutboxItem) -> DeliveryReceipt:
        body, headers = self.build_request(item)
        await self._http.request(
            "POST",
            self._url,
            content=body,
            headers=headers,
            idempotent=True,
            expected=range(200, 300),
        )
        return DeliveryReceipt(
            provider=self.provider, provider_message_id=_page(item, "").dedup_key
        )

    async def find_previous_delivery(self, item: OutboxItem) -> DeliveryReceipt | None:
        raise CapabilityUnavailable("paging.webhook", "receivers expose no delivery lookup")


def _pagerduty_error(response: httpx.Response) -> tuple[str | None, str]:
    try:
        data = response.json()
    except ValueError:
        return None, response.text[:200]
    if isinstance(data, dict):
        errors = data.get("errors")
        message = str(data.get("message") or "")
        if isinstance(errors, list):
            message = f"{message}: {'; '.join(str(e) for e in errors)}"
        return None, message
    return None, str(data)


class PagerDutyPager:
    """Pages through PagerDuty Events API v2 (one integration routing key); one incident
    per request, keyed by ``incident_key`` (see the module notes)."""

    def __init__(
        self,
        *,
        routing_key: str,
        source: str = "relay",
        events_url: str = PAGERDUTY_EVENTS_URL,
        timeouts: HttpTimeouts | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._routing_key = routing_key
        self._source = source
        self._url = events_url
        client = create_client(timeouts=timeouts or HttpTimeouts(read=10.0), transport=transport)
        self._http = ProviderHttp(
            "pagerduty", client, secrets=[routing_key], error_parser=_pagerduty_error
        )

    @property
    def channel(self) -> OutboxChannel:
        return OutboxChannel.PAGE

    @property
    def provider(self) -> str:
        return "pagerduty"

    @property
    def idempotent_retries(self) -> bool:
        return True

    async def aclose(self) -> None:
        await self._http.client.aclose()

    def build_event(self, item: OutboxItem) -> dict[str, Any]:
        page = _page(item, self.provider)
        action = event_action(page, self.provider)
        event: dict[str, Any] = {
            "routing_key": self._routing_key,
            "event_action": action,
            "dedup_key": incident_key(page),
        }
        if action != "trigger":
            # acknowledge/resolve take only the routing and dedup keys.
            return event
        details: dict[str, str] = {**_forwarded_details(page), "contact": page.contact}
        if page.request_id:
            details["request_id"] = page.request_id
        event["payload"] = {
            "summary": page.summary[:1024],
            "source": self._source,
            "severity": _PD_SEVERITY[page.severity],
            "custom_details": details,
        }
        if page.ack_url:
            event["links"] = [{"href": page.ack_url, "text": "Acknowledge in Relay"}]
        return event

    async def deliver(self, item: OutboxItem) -> DeliveryReceipt:
        response = await self._http.request(
            "POST", self._url, json=self.build_event(item), idempotent=True, expected=(202,)
        )
        dedup_key = incident_key(_page(item, self.provider))
        try:
            data = response.json()
            if isinstance(data, dict) and data.get("dedup_key"):
                dedup_key = str(data["dedup_key"])
        except ValueError:
            pass
        return DeliveryReceipt(provider=self.provider, provider_message_id=dedup_key)

    async def find_previous_delivery(self, item: OutboxItem) -> DeliveryReceipt | None:
        raise CapabilityUnavailable("paging.pagerduty", "Events API v2 has no delivery lookup")


class CompositePager:
    """Delivers each page to every configured target concurrently.

    Succeeds only when every target accepted the page. Because every target deduplicates on
    ``dedup_key``, retrying the whole page after a partial failure re-sends to targets that
    already accepted it without creating second incidents. A permanent rejection by any
    target makes the page fail permanently (the row goes ``dead`` and operators are
    notified): a misconfigured pager must be visible, not masked by another target.
    """

    def __init__(self, targets: Sequence[Deliverer]) -> None:
        if not targets:
            raise ValueError("CompositePager needs at least one target")
        for target in targets:
            if target.channel is not OutboxChannel.PAGE or not target.idempotent_retries:
                raise ValueError(f"{target.provider} is not an idempotent paging target")
        self._targets = tuple(targets)

    @property
    def channel(self) -> OutboxChannel:
        return OutboxChannel.PAGE

    @property
    def provider(self) -> str:
        return "+".join(t.provider for t in self._targets)

    @property
    def idempotent_retries(self) -> bool:
        return True

    async def deliver(self, item: OutboxItem) -> DeliveryReceipt:
        results = await asyncio.gather(
            *(t.deliver(item) for t in self._targets), return_exceptions=True
        )
        failures: list[tuple[str, BaseException]] = []
        accepted: list[str] = []
        for target, result in zip(self._targets, results, strict=True):
            if isinstance(result, BaseException):
                if not isinstance(result, Exception):
                    raise result  # cancellation and other control flow propagate
                failures.append((target.provider, result))
            else:
                accepted.append(target.provider)
        if not failures:
            return DeliveryReceipt(
                provider=self.provider, provider_message_id=_page(item, self.provider).dedup_key
            )
        summary = "; ".join(f"{name}: {exc}" for name, exc in failures)
        ok = ", ".join(accepted) or "none"
        permanent = any(
            isinstance(exc, ProviderError) and not exc.retryable and not exc.ambiguous
            for _, exc in failures
        )
        raise ProviderError(
            self.provider,
            f"page not accepted by every target (accepted: {ok}): {summary}",
            retryable=not permanent,
        )

    async def find_previous_delivery(self, item: OutboxItem) -> DeliveryReceipt | None:
        raise CapabilityUnavailable("paging", "paging targets expose no delivery lookup")


def build_pager(
    settings: PagingSettings,
    *,
    timeouts: HttpTimeouts | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> Deliverer:
    """The pager for the configured targets; ``CapabilityUnavailable`` if none is."""
    targets: list[Deliverer] = []
    if settings.webhook_url and settings.webhook_secret is not None:
        targets.append(
            WebhookPager(
                url=settings.webhook_url,
                secret=settings.webhook_secret.get_secret_value(),
                timeouts=timeouts,
                transport=transport,
            )
        )
    if settings.pagerduty_routing_key is not None:
        targets.append(
            PagerDutyPager(
                routing_key=settings.pagerduty_routing_key.get_secret_value(),
                timeouts=timeouts,
                transport=transport,
            )
        )
    if not targets:
        raise CapabilityUnavailable(
            "paging",
            "missing RELAY_PAGING__WEBHOOK_URL + RELAY_PAGING__WEBHOOK_SECRET "
            "or RELAY_PAGING__PAGERDUTY_ROUTING_KEY",
        )
    return targets[0] if len(targets) == 1 else CompositePager(targets)
