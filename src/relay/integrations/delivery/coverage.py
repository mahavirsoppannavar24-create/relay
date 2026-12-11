"""Delivery coverage: outbound messages that no configured deliverer can send.

The outbox accepts every channel; the dispatcher only claims channels it has a deliverer
for (a capability whose credentials are configured). A page enqueued while paging is not
configured therefore waits in ``pending`` indefinitely -- an emergency that pages nobody
on that channel. Producers keep enqueuing (configuring the provider later delivers the
backlog, and the companion SMS or e-mail to the same contact still goes out), so the gap
has to be made loud instead:

* ``policy_gaps``: on-call contacts of active policies routed to a channel that is not
  available. ``relay worker`` logs these at error level at start; ``/readyz`` reports them
  as ``delivery: degraded`` (the replica stays in rotation: it is a configuration fault,
  not a reason to refuse carrier webhooks); ``/v1/capabilities`` names them in the detail
  of the channel's capability.
* ``undeliverable``: pending rows per portfolio and channel with no deliverer. The worker
  publishes ``relay.outbox.undeliverable{relay.channel}`` from it and the operator console
  lists it (``GET /v1/delivery/undeliverable``).

Both are computed from the reporting process's own configuration; the API and the worker
are deployed with the same settings.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime

from relay.config.capabilities import CapabilityStatus
from relay.domain.enums import OutboxChannel
from relay.policy.loader import parse_policy
from relay.policy.model import Policy
from relay.storage.db import Connection, Database

CHANNEL_CAPABILITY: Mapping[OutboxChannel, str] = {
    OutboxChannel.SMS: "messaging.sms",
    OutboxChannel.EMAIL: "messaging.email",
    OutboxChannel.PAGE: "paging",
}


def unavailable_channels(
    capabilities: Mapping[str, CapabilityStatus],
) -> dict[OutboxChannel, tuple[str, ...]]:
    """Channels without a deliverer, with the missing settings of each."""
    out: dict[OutboxChannel, tuple[str, ...]] = {}
    for channel, name in CHANNEL_CAPABILITY.items():
        status = capabilities.get(name)
        if status is None or not status.available:
            out[channel] = status.missing if status is not None else ()
    return out


@dataclass(frozen=True, slots=True)
class PolicyGap:
    portfolio: str
    policy_version: int
    contact: str
    channel: OutboxChannel
    reachable_otherwise: bool
    """Whether another of the contact's routes is available (an emergency then still
    reaches them, just not on this channel)."""

    def describe(self) -> str:
        fallback = "" if self.reachable_otherwise else "; this contact is not reachable at all"
        return (
            f"{self.portfolio} (policy v{self.policy_version}): on-call contact "
            f"{self.contact!r} is routed to {self.channel.value}, which is unavailable{fallback}"
        )


def contact_routes(policy: Policy, contact_name: str) -> list[OutboxChannel]:
    """Channels an emergency page to this contact is enqueued on: the pager when the contact
    has one, plus SMS, else e-mail (the workflow and the safety escalator agree on this)."""
    contact = policy.contacts[contact_name]
    routes: list[OutboxChannel] = []
    if contact.pager:
        routes.append(OutboxChannel.PAGE)
    if contact.sms:
        routes.append(OutboxChannel.SMS)
    elif contact.email:
        routes.append(OutboxChannel.EMAIL)
    return routes


def policy_gaps(
    portfolio: str,
    version: int,
    policy: Policy,
    unavailable: Collection[OutboxChannel],
) -> list[PolicyGap]:
    gaps: list[PolicyGap] = []
    seen: set[str] = set()
    for step in policy.safety.on_call_chain:
        if step.contact in seen:
            continue
        seen.add(step.contact)
        routes = contact_routes(policy, step.contact)
        usable = [r for r in routes if r not in unavailable]
        for route in routes:
            if route in unavailable:
                gaps.append(PolicyGap(portfolio, version, step.contact, route, bool(usable)))
    return gaps


async def active_policy_gaps(
    conn: Connection, unavailable: Collection[OutboxChannel]
) -> list[PolicyGap]:
    if not unavailable:
        return []
    rows = await conn.fetch(
        """
        SELECT p.slug, v.version, v.document
        FROM policy_versions v JOIN portfolios p ON p.id = v.portfolio_id
        WHERE v.is_active
        ORDER BY p.slug
        """
    )
    gaps: list[PolicyGap] = []
    for row in rows:
        policy = parse_policy(row["document"])
        gaps.extend(policy_gaps(row["slug"], int(row["version"]), policy, unavailable))
    return gaps


@dataclass(frozen=True, slots=True)
class Undeliverable:
    portfolio: str
    portfolio_id: uuid.UUID
    channel: OutboxChannel
    pending: int
    oldest: datetime


async def undeliverable(
    conn: Connection,
    channels: Collection[OutboxChannel],
    *,
    portfolios: Sequence[str] | None = None,
) -> list[Undeliverable]:
    """Pending outbox rows on ``channels`` (those without a deliverer), per portfolio."""
    if not channels:
        return []
    rows = await conn.fetch(
        """
        SELECT p.slug, o.portfolio_id, o.channel, count(*) AS pending,
               min(o.created_at) AS oldest
        FROM outbox o JOIN portfolios p ON p.id = o.portfolio_id
        WHERE o.status = 'pending' AND o.channel = ANY($1::text[])
          AND ($2::text[] IS NULL OR p.slug = ANY($2))
        GROUP BY p.slug, o.portfolio_id, o.channel
        ORDER BY min(o.created_at)
        """,
        sorted(c.value for c in channels),
        list(portfolios) if portfolios is not None else None,
    )
    return [
        Undeliverable(
            r["slug"], r["portfolio_id"], OutboxChannel(r["channel"]), r["pending"], r["oldest"]
        )
        for r in rows
    ]


class CoverageCheck:
    """Policy gaps for a fixed configuration, re-read from the database at most every
    ``ttl_s`` (readiness probes run every few seconds; policies change rarely)."""

    def __init__(self, capabilities: Mapping[str, CapabilityStatus], *, ttl_s: float = 60.0):
        self.unavailable = unavailable_channels(capabilities)
        self._ttl = ttl_s
        self._at: float | None = None
        self._gaps: list[PolicyGap] = []
        self._lock = asyncio.Lock()

    async def gaps(self, db: Database) -> list[PolicyGap]:
        if not self.unavailable:
            return []
        loop = asyncio.get_running_loop()
        async with self._lock:
            if self._at is None or loop.time() - self._at >= self._ttl:
                async with db.acquire() as conn:
                    self._gaps = await active_policy_gaps(conn, self.unavailable)
                self._at = loop.time()
            return list(self._gaps)


__all__ = [
    "CHANNEL_CAPABILITY",
    "CoverageCheck",
    "PolicyGap",
    "Undeliverable",
    "active_policy_gaps",
    "contact_routes",
    "policy_gaps",
    "unavailable_channels",
    "undeliverable",
]
