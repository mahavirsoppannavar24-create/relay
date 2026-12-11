"""Twilio Programmable Messaging: outbound SMS, reconciliation and status callbacks.

API (https://www.twilio.com/docs/messaging/api/message-resource):

* Send: ``POST /2010-04-01/Accounts/{AccountSid}/Messages.json`` (form-encoded ``To``,
  ``Body``, ``From`` or ``MessagingServiceSid``, ``StatusCallback``), HTTP Basic auth with
  the account SID and auth token, ``201`` with the Message resource (``sid``, ``status``).
  Errors carry a JSON body ``{"code", "message", "more_info", "status"}``.
* Read: ``GET .../Messages.json`` filtered by ``To`` / ``From``, newest first by
  ``DateSent``, paged through ``next_page_uri``.
* Status callbacks: Twilio POSTs ``MessageSid``, ``MessageStatus`` and ``ErrorCode`` to the
  ``StatusCallback`` URL on every status change after creation (not for the initial status).
  Callbacks can arrive more than once and out of order.

Twilio Messaging has no idempotency key, so a send that times out is ambiguous. The status
callback URL carries the outbox id, which lets the callback resolve the row directly; when
no callback arrives, ``find_previous_delivery`` lists recent messages to the same recipient
and matches the body.

Body matching only works if the body Twilio stores is a deterministic function of the outbox
row. Two provider features would break that: Smart Encoding (a Messaging Service setting
that transliterates Unicode punctuation to GSM-7, see
twilio.com/docs/messaging/services/smart-encoding-char-list) and message-body redaction.
Therefore:

* ``sms_wire_body`` transliterates the common Unicode punctuation (curly quotes, dashes,
  ellipsis, Unicode spaces, zero-width characters) locally, and every send carries
  ``SmartEncoded=false``, so the stored body is exactly the body we sent and Smart Encoding
  on the service cannot rewrite it after the fact.
* Matching compares bodies under a fold (NFC, the same transliteration, whitespace removed),
  so a service that applies Smart Encoding regardless still matches.
* A candidate message (outbound, same To/From, inside the scan window) that comes back
  without a body cannot be compared. If no candidate matched and one of them had no body,
  ``find_previous_delivery`` raises ``CapabilityUnavailable`` instead of returning "absent",
  so the dispatcher's ``unverifiable`` policy decides rather than an automatic resend.
"""

from __future__ import annotations

import enum
import logging
import unicodedata
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

from relay.config.settings import TwilioSettings
from relay.domain.enums import OutboxChannel, OutboxStatus
from relay.domain.errors import CapabilityUnavailable, ConfigurationError, ProviderError
from relay.integrations.delivery.protocol import DeliveryReceipt, OutboxItem, SmsPayload
from relay.integrations.httpclient import HttpTimeouts, ProviderHttp, create_client
from relay.storage.db import Connection
from relay.storage.dedupe import first_delivery
from relay.storage.notify import Change, ChangeKind, notify_change

log = logging.getLogger(__name__)

PROVIDER = "twilio"

# Message statuses (Message resource "Status values") -> outbox status.
_STATUS_MAP: dict[str, OutboxStatus] = {
    "accepted": OutboxStatus.SENT,
    "scheduled": OutboxStatus.SENT,
    "queued": OutboxStatus.SENT,
    "sending": OutboxStatus.SENT,
    "sent": OutboxStatus.SENT,
    "partially_delivered": OutboxStatus.SENT,
    "delivered": OutboxStatus.DELIVERED,
    "read": OutboxStatus.DELIVERED,
    "undelivered": OutboxStatus.FAILED,
    "failed": OutboxStatus.FAILED,
    "canceled": OutboxStatus.CANCELLED,
}

# Monotonic order of outbox statuses for provider-driven updates. ``dead``/``unknown`` rank
# with "not accepted yet": any callback proves acceptance and therefore supersedes them.
_RANK: dict[str, int] = {
    OutboxStatus.PENDING.value: 0,
    OutboxStatus.IN_FLIGHT.value: 0,
    OutboxStatus.UNKNOWN.value: 0,
    OutboxStatus.DEAD.value: 0,
    OutboxStatus.SENT.value: 1,
    OutboxStatus.DELIVERED.value: 2,
    OutboxStatus.FAILED.value: 2,
    OutboxStatus.CANCELLED.value: 2,
}

TRIAL_PREFIX = "Sent from your Twilio trial account - "
MAX_BODY_CHARS = 1600

# Local transliteration, taken from Twilio's published Smart Encoding table for the
# characters that occur in generated text and templates (quotes, apostrophes, dashes,
# ellipsis, fractions, Unicode spaces), plus look-alikes the table omits (prime, double
# prime, non-breaking hyphen, figure dash, minus sign). Where the table maps a character to
# a blank, Unicode spaces become " " and invisible characters are removed; U+2028/U+2029
# become newlines.
_DOUBLE_QUOTES = "\u00ab\u00bb\u201c\u201d\u201e\u201f\u02ba\u02ee\u2033\uff02"
_SINGLE_QUOTES = "\u2018\u2019\u201a\u201b\u02bb\u02bc\u02b9\u00b4\u2032\uff07"
_DASHES = "\u2010\u2011\u2012\u2013\u2014\u2015\u2212\ufe63\uff0d\u2043\u2022"
_SPACES = [0x0009, 0x00A0, *range(0x2000, 0x200B), 0x202F, 0x205F, 0x3000]
_INVISIBLE = [0x200B, 0x200C, 0x200D, 0x2060, 0xFEFF]
_TRANSLITERATION: dict[int, str] = {
    **dict.fromkeys(map(ord, _DOUBLE_QUOTES), '"'),
    **dict.fromkeys(map(ord, _SINGLE_QUOTES), "'"),
    **dict.fromkeys(map(ord, _DASHES), "-"),
    **dict.fromkeys(_SPACES, " "),
    **dict.fromkeys(_INVISIBLE, ""),
    0x2026: "...",
    0x2039: "<",
    0x203A: ">",
    0x203C: "!!",
    0x2044: "/",
    0x2215: "/",
    0x00BC: "1/4",
    0x00BD: "1/2",
    0x00BE: "3/4",
    0x2217: "*",
    0x2028: "\n",
    0x2029: "\n",
}


def sms_wire_body(body: str) -> str:
    """The exact ``Body`` sent for an outbox body (deterministic, so reconciliation can
    recompute it). Falls back to the original text if transliteration would push it past
    Twilio's 1,600-character limit (``...`` and fractions expand)."""
    wire = unicodedata.normalize("NFC", body).translate(_TRANSLITERATION)
    return wire if len(wire) <= MAX_BODY_CHARS else body


def _fold(text: str) -> str:
    """Comparison key for stored-vs-sent bodies: transliteration-insensitive and
    whitespace-insensitive (providers and carriers may collapse or trim whitespace)."""
    return "".join(unicodedata.normalize("NFC", text).translate(_TRANSLITERATION).split())


def map_message_status(status: str) -> OutboxStatus | None:
    return _STATUS_MAP.get(status.strip().lower())


def _parse_rfc2822(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        return parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None


class TwilioSmsDeliverer:
    """``Deliverer`` for the SMS channel through Twilio Programmable Messaging."""

    def __init__(
        self,
        *,
        account_sid: str,
        auth_token: str,
        from_number: str | None = None,
        messaging_service_sid: str | None = None,
        api_base_url: str = "https://api.twilio.com",
        timeouts: HttpTimeouts | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        reconcile_skew: timedelta = timedelta(minutes=5),
        max_scan_pages: int = 5,
        page_size: int = 100,
    ) -> None:
        if not (from_number or messaging_service_sid):
            raise ConfigurationError(
                "messaging.sms",
                ["RELAY_TWILIO__MESSAGING_SERVICE_SID or RELAY_TWILIO__FROM_NUMBER is required"],
            )
        self._sid = account_sid
        self._from = from_number
        self._service = messaging_service_sid
        self._skew = reconcile_skew
        self._max_pages = max_scan_pages
        self._page_size = page_size
        client = create_client(
            timeouts=timeouts or HttpTimeouts(),
            base_url=api_base_url,
            auth=(account_sid, auth_token),
            transport=transport,
        )
        self._http = ProviderHttp(PROVIDER, client, secrets=[auth_token])
        self._messages_path = f"/2010-04-01/Accounts/{account_sid}/Messages.json"

    @classmethod
    def from_settings(cls, settings: TwilioSettings, **kwargs: Any) -> TwilioSmsDeliverer:
        missing = []
        if not settings.account_sid:
            missing.append("RELAY_TWILIO__ACCOUNT_SID")
        if settings.auth_token is None:
            missing.append("RELAY_TWILIO__AUTH_TOKEN")
        if missing:
            raise ConfigurationError("messaging.sms", [f"missing {m}" for m in missing])
        assert settings.account_sid is not None
        assert settings.auth_token is not None
        return cls(
            account_sid=settings.account_sid,
            auth_token=settings.auth_token.get_secret_value(),
            from_number=settings.from_number,
            messaging_service_sid=settings.messaging_service_sid,
            api_base_url=settings.api_base_url,
            **kwargs,
        )

    @property
    def channel(self) -> OutboxChannel:
        return OutboxChannel.SMS

    @property
    def provider(self) -> str:
        return PROVIDER

    @property
    def idempotent_retries(self) -> bool:
        return False

    async def aclose(self) -> None:
        await self._http.client.aclose()

    def _payload(self, item: OutboxItem) -> SmsPayload:
        if not isinstance(item.payload, SmsPayload):
            raise ProviderError(PROVIDER, f"outbox item {item.id} is not an SMS payload")
        return item.payload

    def _sender(self, payload: SmsPayload) -> tuple[str | None, str | None]:
        """(From, MessagingServiceSid). An explicit per-message sender wins."""
        if payload.from_number:
            return payload.from_number, self._service
        if self._from and not self._service:
            return self._from, None
        return None, self._service

    async def deliver(self, item: OutboxItem) -> DeliveryReceipt:
        payload = self._payload(item)
        from_, service = self._sender(payload)
        # SmartEncoded=false: the stored body must be the body we sent (see module notes).
        form = {"To": payload.to, "Body": sms_wire_body(payload.body), "SmartEncoded": "false"}
        if from_:
            form["From"] = from_
        if service:
            form["MessagingServiceSid"] = service
        if item.status_callback_url:
            form["StatusCallback"] = item.status_callback_url
        response = await self._http.request(
            "POST", self._messages_path, data=form, expected=(200, 201)
        )
        try:
            body = response.json()
            sid = str(body["sid"])
        except (ValueError, KeyError, TypeError):
            # Accepted (2xx) but unreadable: the message exists and we cannot name it.
            raise ProviderError(
                PROVIDER, "message created but response unreadable", ambiguous=True, retryable=True
            ) from None
        status = map_message_status(str(body.get("status") or "")) or OutboxStatus.SENT
        return DeliveryReceipt(
            provider=PROVIDER,
            provider_message_id=sid,
            status=status if status is not OutboxStatus.CANCELLED else OutboxStatus.SENT,
            accepted_at=_parse_rfc2822(body.get("date_created")),
        )

    def _is_candidate(self, msg: dict[str, Any], payload: SmsPayload, from_: str | None) -> bool:
        """An outbound message from our sender to the recipient: it could be this item."""
        if not str(msg.get("direction") or "").startswith("outbound"):
            return False
        if msg.get("to") != payload.to:
            return False
        if from_ and msg.get("from") != from_:
            return False
        return not (
            not from_
            and self._service
            and msg.get("messaging_service_sid") not in (None, self._service)
        )

    @staticmethod
    def _body_matches(stored: str, payload: SmsPayload) -> bool:
        key = _fold(stored)
        sent = sms_wire_body(payload.body)
        return key in (_fold(sent), _fold(TRIAL_PREFIX + sent))

    async def find_previous_delivery(self, item: OutboxItem) -> DeliveryReceipt | None:
        """Search recent outbound messages to the recipient for this item's body.

        Returns ``None`` only after scanning back past ``item.created_at - skew`` (or to the
        end of the list); raises a retryable ``ProviderError`` if the page budget ran out
        first, because "not found in the pages we read" is not evidence of absence.
        """
        payload = self._payload(item)
        from_, _ = self._sender(payload)
        params: dict[str, str] = {"To": payload.to, "PageSize": str(self._page_size)}
        if from_:
            params["From"] = from_
        cutoff = item.created_at - self._skew
        matches: list[dict[str, Any]] = []
        bodiless = 0
        url: str | None = self._messages_path
        query: dict[str, str] | None = params
        reached_cutoff = False
        pages = 0
        while url is not None and pages < self._max_pages:
            response = await self._http.request("GET", url, params=query, expected=(200,))
            query = None  # next_page_uri already carries the filters and page token
            pages += 1
            data = response.json()
            for msg in data.get("messages") or []:
                created = _parse_rfc2822(msg.get("date_created"))
                if created is not None and created < cutoff:
                    # Sorted newest first by DateSent; a message without date_sent (still
                    # queued) gives no ordering information, so only sent ones end the scan.
                    if msg.get("date_sent"):
                        reached_cutoff = True
                    continue
                if not self._is_candidate(msg, payload, from_):
                    continue
                stored = msg.get("body")
                if not isinstance(stored, str) or not stored.strip():
                    # Redacted (content retention "discard", account redaction) or
                    # otherwise withheld: neither evidence of this send nor of its absence.
                    bodiless += 1
                elif self._body_matches(stored, payload):
                    matches.append(msg)
            if reached_cutoff:
                break
            next_uri = data.get("next_page_uri")
            url = str(next_uri) if next_uri else None
        if matches:
            earliest = min(
                matches,
                key=lambda m: _parse_rfc2822(m.get("date_created")) or item.created_at,
            )
            if len(matches) > 1:
                log.warning(
                    "several Twilio messages match one outbox item",
                    extra={"outbox_id": str(item.id), "matches": len(matches)},
                )
            status = map_message_status(str(earliest.get("status") or "")) or OutboxStatus.SENT
            return DeliveryReceipt(
                provider=PROVIDER,
                provider_message_id=str(earliest["sid"]),
                status=status,
                accepted_at=_parse_rfc2822(earliest.get("date_created")),
            )
        if bodiless:
            raise CapabilityUnavailable(
                "messaging.sms.reconciliation",
                f"{bodiless} candidate message(s) to the recipient were returned without a "
                "body (content redaction); cannot tell whether this item was sent",
            )
        if reached_cutoff or url is None:
            return None
        raise ProviderError(
            PROVIDER,
            f"reconciliation scan stopped after {pages} pages without reaching the cutoff",
            retryable=True,
        )


class CallbackResult(enum.Enum):
    APPLIED = "applied"
    DUPLICATE = "duplicate"  # same (MessageSid, MessageStatus) seen before
    STALE = "stale"  # out-of-order callback; row already at an equal or later status
    IGNORED = "ignored"  # status value not tracked
    UNKNOWN_ROW = "unknown_row"
    FOREIGN_SID = "foreign_sid"  # a second provider message for one row: duplicate evidence


@dataclass(frozen=True, slots=True)
class StatusCallback:
    outbox_id: uuid.UUID
    message_sid: str
    message_status: str
    error_code: str | None = None


async def apply_status_callback(
    conn: Connection, callback: StatusCallback, *, now: datetime
) -> CallbackResult:
    """Apply one Twilio status callback to its outbox row. Run inside a transaction.

    Statuses only move forward (``sent`` -> ``delivered``/``failed``); a late ``sent`` after
    ``delivered`` changes nothing, and once a terminal status is recorded it stays. Dedupe
    on ``(MessageSid, MessageStatus)`` happens in the same transaction as the update.
    """
    if not await first_delivery(
        conn, PROVIDER, f"{callback.message_sid}:{callback.message_status}"
    ):
        return CallbackResult.DUPLICATE
    new = map_message_status(callback.message_status)
    if new is None:
        log.info("untracked Twilio message status", extra={"status": callback.message_status})
        return CallbackResult.IGNORED
    row = await conn.fetchrow(
        "SELECT status, provider, provider_message_id, portfolio_id FROM outbox"
        " WHERE id = $1 FOR UPDATE",
        callback.outbox_id,
    )
    if row is None:
        log.warning(
            "status callback for unknown outbox row", extra={"outbox_id": str(callback.outbox_id)}
        )
        return CallbackResult.UNKNOWN_ROW
    existing_sid = row["provider_message_id"]
    if existing_sid and existing_sid != callback.message_sid:
        # Two provider messages exist for one outbox row (a resend after an unresolved
        # ambiguity). Record the evidence; the first message's status stays authoritative.
        await conn.execute(
            """
            UPDATE outbox SET last_error = left('[duplicate-send] twilio message ' || $2 ||
                                              ' also exists; ' || COALESCE(last_error, ''), 1000),
                              updated_at = $3
             WHERE id = $1
            """,
            callback.outbox_id,
            callback.message_sid,
            now,
        )
        return CallbackResult.FOREIGN_SID
    if _RANK[new.value] <= _RANK[row["status"]]:
        if existing_sid is None:
            await conn.execute(
                "UPDATE outbox SET provider = $2, provider_message_id = $3 WHERE id = $1",
                callback.outbox_id,
                PROVIDER,
                callback.message_sid,
            )
        return CallbackResult.STALE
    error = None
    if new is OutboxStatus.FAILED:
        error = f"twilio reported {callback.message_status}" + (
            f" (error {callback.error_code})" if callback.error_code else ""
        )
    await conn.execute(
        """
        UPDATE outbox
           SET status = $2, provider = $3, provider_message_id = $4,
               sent_at = COALESCE(sent_at, $5),
               delivered_at = CASE WHEN $2 = 'delivered' THEN $5 ELSE delivered_at END,
               last_error = COALESCE($6, last_error),
               unknown_since = NULL,
               updated_at = $5
         WHERE id = $1
        """,
        callback.outbox_id,
        new.value,
        PROVIDER,
        callback.message_sid,
        now,
        error,
    )
    if new in (OutboxStatus.FAILED, OutboxStatus.CANCELLED):
        await notify_change(
            conn,
            Change(
                ChangeKind.OUTBOX,
                row["portfolio_id"],
                str(callback.outbox_id),
                {"status": new.value},
            ),
        )
    return CallbackResult.APPLIED
