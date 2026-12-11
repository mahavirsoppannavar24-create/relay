"""Outbound delivery contracts: outbox payload shapes and the per-channel deliverer seam.

Producers (workflow activities, the inbox router, voice-session follow-ups) never call a
provider directly; they insert an outbox row with one of the payloads below inside the
transaction that causes the message. The dispatcher hands claimed rows to the
``Deliverer`` registered for the row's channel.
"""

from __future__ import annotations

import re
import uuid
from datetime import datetime
from typing import Annotated, Protocol

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

from relay.domain.enums import OutboxChannel, OutboxStatus, Severity

_E164 = re.compile(r"^\+[1-9]\d{6,14}$")


def _e164(value: str) -> str:
    if not _E164.match(value):
        raise ValueError("must be an E.164 phone number")
    return value


E164 = Annotated[str, AfterValidator(_e164)]


class _Payload(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class SmsPayload(_Payload):
    to: E164
    body: str = Field(min_length=1, max_length=1600)
    from_number: E164 | None = None
    """Overrides the configured sender (number or messaging service) when set."""


class EmailPayload(_Payload):
    to: str = Field(min_length=3)
    subject: str = Field(min_length=1, max_length=998)
    text: str = Field(min_length=1)
    reply_to: str | None = None
    in_reply_to: str | None = None
    """Message-ID of the inbound email this answers, so mail clients thread the reply."""


class PagePayload(_Payload):
    dedup_key: str = Field(min_length=1, max_length=255)
    """Stable incident key: re-sending the same page must not open a second incident."""
    severity: Severity
    summary: str = Field(min_length=1, max_length=1024)
    details: dict[str, str] = Field(default_factory=dict)
    contact: str
    """Policy contact name being paged (escalation step)."""
    request_id: str | None = None
    ack_url: str | None = None


type OutboxPayload = SmsPayload | EmailPayload | PagePayload

PAYLOAD_TYPES: dict[OutboxChannel, type[_Payload]] = {
    OutboxChannel.SMS: SmsPayload,
    OutboxChannel.EMAIL: EmailPayload,
    OutboxChannel.PAGE: PagePayload,
}


class NewOutboxMessage(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    portfolio_id: uuid.UUID
    idempotency_key: str = Field(min_length=1, max_length=255)
    channel: OutboxChannel
    recipient: str
    payload: SmsPayload | EmailPayload | PagePayload
    conversation_id: uuid.UUID | None = None
    request_id: uuid.UUID | None = None
    urgent: bool = False
    """Urgent messages ignore quiet hours and are claimed ahead of others."""
    not_before: datetime | None = None

    @model_validator(mode="after")
    def _payload_matches_channel(self) -> NewOutboxMessage:
        expected = PAYLOAD_TYPES[self.channel]
        if not isinstance(self.payload, expected):
            raise ValueError(f"{self.channel.value} messages need a {expected.__name__}")
        return self


class OutboxItem(BaseModel):
    """A claimed outbox row as seen by a deliverer."""

    model_config = ConfigDict(frozen=True)

    id: uuid.UUID
    portfolio_id: uuid.UUID
    idempotency_key: str
    channel: OutboxChannel
    recipient: str
    payload: SmsPayload | EmailPayload | PagePayload
    attempts: int
    created_at: datetime
    status_callback_url: str | None = None


class DeliveryReceipt(BaseModel):
    model_config = ConfigDict(frozen=True)

    provider: str
    provider_message_id: str
    status: OutboxStatus = OutboxStatus.SENT
    accepted_at: datetime | None = None


class Deliverer(Protocol):
    @property
    def channel(self) -> OutboxChannel: ...

    @property
    def provider(self) -> str: ...

    @property
    def idempotent_retries(self) -> bool:
        """True when the provider deduplicates resends of the same item by itself (e.g.
        PagerDuty ``dedup_key``), so an ambiguous failure may simply be retried."""
        ...

    async def deliver(self, item: OutboxItem) -> DeliveryReceipt:
        """Hand the item to the provider. Raises ``ProviderError``; ``ambiguous=True`` when the
        provider may have accepted it (e.g. timeout after the request was sent)."""
        ...

    async def find_previous_delivery(self, item: OutboxItem) -> DeliveryReceipt | None:
        """Reconcile an ambiguous attempt: return the provider's record of this item if it
        was accepted, ``None`` if it verifiably was not. Raises ``CapabilityUnavailable`` if
        the provider offers no way to tell."""
        ...
