"""Identity resolution: contact address -> party -> occupancy (lease, unit, property).

The PMS is the system of record; ``parties`` / ``contact_points`` / ``occupancies`` are a
cache of it keyed by external reference. Resolution order:

1. Normalise the address (E.164 phone, lower-case email). An address that cannot be
   normalised resolves to ``unknown`` without touching the PMS.
2. Cache lookup. A cache hit whose parties were all refreshed within ``refresh_interval``
   is answered from the cache.
3. Otherwise query the PMS (tenants by phone/email, their leases, units and properties;
   vendors from a cached vendor list) and upsert the cache. PMS-sourced contact points for
   the address that the PMS no longer reports are removed, so a phone number that moved to
   a different tenant stops resolving to the previous one.
4. PMS unreachable (``ProviderError``, ``CapabilityUnavailable`` or timeout): cached data with
   ``stale=True`` if any exists, otherwise ``unknown``.

Statuses: ``resolved`` (one party; for tenants, one active occupancy -- or none, for a former
tenant), ``ambiguous`` (several parties, or one tenant with several active occupancies; the
dialogue asks and ``narrow`` uses the answer) and ``unknown``.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import re
import time
import uuid
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, replace
from datetime import timedelta
from email.utils import parseaddr
from typing import Any

from relay.conversations.protocols import (
    IdentityResolution,
    Occupancy,
    PartyRecord,
    ResolutionStatus,
)
from relay.domain.clock import Clock, SystemClock
from relay.domain.enums import ContactKind, PartyKind
from relay.domain.errors import CapabilityUnavailable, NotFound, ProviderError
from relay.domain.ids import new_uuid7
from relay.domain.refs import ExternalRef
from relay.integrations.pms.protocol import (
    LeaseRecord,
    PropertyManagementSystem,
    PropertyRecord,
    TenantRecord,
    UnitRecord,
    VendorRecord,
)
from relay.storage.db import Connection, Database

log = logging.getLogger(__name__)

# --- normalisation ------------------------------------------------------------------------

_E164 = re.compile(r"^\+[1-9]\d{6,14}$")
_PHONE_PUNCT = re.compile(r"[\s\-().]")
_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def normalize_phone(raw: str, *, default_country_code: str | None = None) -> str | None:
    """Return the E.164 form of ``raw`` or ``None``.

    Carriers deliver E.164 already; this exists for numbers typed by people (``(555)
    555-0100``) and ``tel:`` URIs. National numbers are only accepted when a default
    country calling code is configured -- guessing a country would mis-route.
    """
    value = raw.strip()
    if value.lower().startswith("tel:"):
        value = value[4:]
    value = _PHONE_PUNCT.sub("", value)
    if value.startswith("00"):
        value = "+" + value[2:]
    if not value.startswith("+"):
        if default_country_code is None or not value.isdigit():
            return None
        if value.startswith(default_country_code) and len(value) > 10:
            value = "+" + value
        else:
            value = f"+{default_country_code}{value.lstrip('0')}"
    return value if _E164.match(value) else None


def normalize_email(raw: str) -> str | None:
    """Lower-case address from ``a@b.c``, ``mailto:a@b.c`` or ``Name <a@b.c>``."""
    value = raw.strip()
    if value.lower().startswith("mailto:"):
        value = value[7:]
    _, address = parseaddr(value)
    address = address.strip().lower()
    return address if _EMAIL.match(address) else None


def normalize_address(
    kind: ContactKind, raw: str, *, default_country_code: str | None = None
) -> str | None:
    if kind is ContactKind.PHONE:
        return normalize_phone(raw, default_country_code=default_country_code)
    return normalize_email(raw)


# --- narrowing ----------------------------------------------------------------------------

_WORD = re.compile(r"[a-z0-9]+")
_UNIT_WORDS = frozenset({"unit", "apt", "apartment", "suite", "ste", "no", "number", "flat"})
_STREET_WORDS = frozenset(
    {
        "st", "street", "ave", "avenue", "rd", "road", "blvd", "boulevard", "dr", "drive",
        "ln", "lane", "ct", "court", "pl", "place", "way", "the", "apartments", "building",
        "north", "south", "east", "west", "n", "s", "e", "w", "and", "at", "on", "in",
    }
)  # fmt: skip


def _tokens(text: str) -> list[str]:
    return _WORD.findall(text.lower())


def _unit_core(label: str) -> str:
    return "".join(t for t in _tokens(label) if t not in _UNIT_WORDS)


def _mentions_unit(stated: list[str], label: str) -> bool:
    core = _unit_core(label)
    if not core:
        return False
    # "4b", "4 b", "unit 4B", "#4B": compare against single tokens and adjacent pairs.
    candidates = set(stated) | {a + b for a, b in itertools.pairwise(stated)}
    return core in candidates


def _mentions_street(stated: list[str], property_label: str) -> bool:
    label = {t for t in _tokens(property_label) if t not in _STREET_WORDS}
    distinctive = {t for t in stated if t not in _STREET_WORDS and (len(t) >= 3 or t.isdigit())}
    return bool(label & distinctive)


def _mentions_name(stated: list[str], display_name: str) -> bool:
    names = {t for t in _tokens(display_name) if len(t) >= 2}
    return bool(names & set(stated))


# --- resolver -----------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _Cached:
    party: PartyRecord
    fresh: bool


class PgIdentityResolver:
    def __init__(
        self,
        db: Database,
        pms: PropertyManagementSystem | None,
        refresh_interval: timedelta,
        *,
        clock: Clock | None = None,
        pms_timeout: timedelta = timedelta(seconds=4),
        vendor_list_ttl: timedelta = timedelta(minutes=15),
        default_country_code: str | None = None,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._db = db
        self._pms = pms
        self._refresh = refresh_interval
        self._clock = clock or SystemClock()
        self._pms_timeout = pms_timeout.total_seconds()
        self._vendor_ttl = vendor_list_ttl.total_seconds()
        self._country = default_country_code
        self._monotonic = monotonic
        self._vendors: tuple[float, Sequence[VendorRecord]] | None = None
        self._vendor_lock = asyncio.Lock()

    async def resolve(
        self, *, portfolio_id: uuid.UUID, kind: ContactKind, address: str
    ) -> IdentityResolution:
        normalized = normalize_address(kind, address, default_country_code=self._country)
        if normalized is None:
            return _unknown(f"{kind.value}:invalid_address")
        cached = await self._load_cached(portfolio_id, kind, normalized)
        if cached and all(c.fresh for c in cached):
            return _classify([c.party for c in cached], f"{kind.value}:cache")
        if self._pms is None:
            # Without a PMS the cache (operator-maintained) is the system of record.
            return _classify([c.party for c in cached], f"{kind.value}:cache")
        try:
            async with asyncio.timeout(self._pms_timeout):
                parties = await self._refresh_from_pms(self._pms, portfolio_id, kind, normalized)
        except (ProviderError, CapabilityUnavailable, TimeoutError) as exc:
            log.warning(
                "pms lookup failed; using cached identity",
                extra={"portfolio_id": str(portfolio_id), "error": type(exc).__name__},
            )
            if cached:
                resolution = _classify([c.party for c in cached], f"{kind.value}:cache")
                return replace(resolution, stale=not all(c.fresh for c in cached))
            return _unknown(f"{kind.value}:pms_unavailable")
        return _classify(parties, f"{kind.value}:pms")

    async def narrow(self, resolution: IdentityResolution, *, stated: str) -> IdentityResolution:
        if resolution.status is not ResolutionStatus.AMBIGUOUS:
            return resolution
        stated_tokens = _tokens(stated)
        if not stated_tokens:
            return resolution
        parties = resolution.candidates or ((resolution.party,) if resolution.party else ())
        options: list[tuple[PartyRecord, Occupancy | None]] = []
        for party in parties:
            active = party.active_occupancies
            if active:
                options.extend((party, occ) for occ in active)
            else:
                options.append((party, None))

        matchers: list[tuple[str, Callable[[tuple[PartyRecord, Occupancy | None]], bool]]] = [
            (
                "stated_unit",
                lambda o: o[1] is not None and _mentions_unit(stated_tokens, o[1].unit_label),
            ),
            (
                "stated_street",
                lambda o: o[1] is not None and _mentions_street(stated_tokens, o[1].property_label),
            ),
            ("stated_name", lambda o: _mentions_name(stated_tokens, o[0].display_name)),
        ]
        remaining = options
        methods: list[str] = []
        for method, matches in matchers:
            hit = [o for o in remaining if matches(o)]
            # A cue that matches nothing, or every remaining option, carries no information;
            # cues only ever shrink the set (narrowing never widens).
            if hit and len(hit) < len(remaining):
                remaining = hit
                methods.append(method)
        if not methods:
            return resolution
        method = "+".join(methods)
        if len(remaining) == 1:
            party, occupancy = remaining[0]
            return IdentityResolution(
                status=ResolutionStatus.RESOLVED,
                party=party,
                candidates=(party,),
                occupancy=occupancy,
                method=method,
                stale=resolution.stale,
            )
        narrowed = tuple(dict.fromkeys(p for p, _ in remaining))
        return IdentityResolution(
            status=ResolutionStatus.AMBIGUOUS,
            party=narrowed[0] if len(narrowed) == 1 else None,
            candidates=narrowed,
            occupancy=None,
            method=method,
            stale=resolution.stale,
        )

    # --- cache -----------------------------------------------------------------------------

    async def _load_cached(
        self, portfolio_id: uuid.UUID, kind: ContactKind, address: str
    ) -> list[_Cached]:
        cutoff = self._clock.now() - self._refresh
        async with self._db.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT p.id, p.refreshed_at FROM contact_points c
                JOIN parties p ON p.id = c.party_id
                WHERE c.portfolio_id = $1 AND c.kind = $2 AND c.address = $3
                ORDER BY p.created_at, p.id
                """,
                portfolio_id,
                kind.value,
                address,
            )
            parties = await load_parties(conn, [r["id"] for r in rows])
        fresh = {r["id"]: r["refreshed_at"] >= cutoff for r in rows}
        return [_Cached(p, fresh[p.id]) for p in parties]

    async def _refresh_from_pms(
        self,
        pms: PropertyManagementSystem,
        portfolio_id: uuid.UUID,
        kind: ContactKind,
        address: str,
    ) -> list[PartyRecord]:
        if kind is ContactKind.PHONE:
            tenants = await pms.find_tenants(phone=address)
        else:
            tenants = await pms.find_tenants(email=address)
        units: dict[ExternalRef, UnitRecord] = {}
        properties: dict[ExternalRef, PropertyRecord] = {}
        tenant_leases: list[tuple[TenantRecord, list[LeaseRecord]]] = []
        for tenant in tenants:
            leases = list(await pms.leases_for_tenant(tenant.ref))
            for lease in leases:
                if lease.unit_ref not in units:
                    units[lease.unit_ref] = await pms.get_unit(lease.unit_ref)
                if lease.property_ref not in properties:
                    properties[lease.property_ref] = await pms.get_property(lease.property_ref)
            tenant_leases.append((tenant, leases))
        vendors = [
            v
            for v in await self._vendor_list(pms)
            if address in (v.phones if kind is ContactKind.PHONE else v.emails)
        ]

        now = self._clock.now()
        async with self._db.transaction() as conn:
            party_ids: list[uuid.UUID] = []
            for tenant, leases in tenant_leases:
                pid = await _upsert_party(
                    conn, portfolio_id, PartyKind.TENANT, tenant.display_name, tenant.ref, now
                )
                party_ids.append(pid)
                await _upsert_contacts(conn, portfolio_id, pid, tenant.phones, tenant.emails)
                await _replace_occupancies(conn, pid, leases, units, properties, now)
            for vendor in vendors:
                pid = await _upsert_party(
                    conn, portfolio_id, PartyKind.VENDOR, vendor.display_name, vendor.ref, now
                )
                party_ids.append(pid)
                await _upsert_contacts(conn, portfolio_id, pid, vendor.phones, vendor.emails)
            # The PMS is authoritative for PMS-sourced contact points of this address.
            await conn.execute(
                """
                DELETE FROM contact_points
                WHERE portfolio_id = $1 AND kind = $2 AND address = $3 AND source = 'pms'
                  AND NOT (party_id = ANY($4::uuid[]))
                """,
                portfolio_id,
                kind.value,
                address,
                party_ids,
            )
            rows = await conn.fetch(
                """
                SELECT c.party_id FROM contact_points c JOIN parties p ON p.id = c.party_id
                WHERE c.portfolio_id = $1 AND c.kind = $2 AND c.address = $3
                ORDER BY p.created_at, p.id
                """,
                portfolio_id,
                kind.value,
                address,
            )
            return await load_parties(conn, [r["party_id"] for r in rows])

    async def _vendor_list(self, pms: PropertyManagementSystem) -> Sequence[VendorRecord]:
        async with self._vendor_lock:
            if (
                self._vendors is not None
                and self._monotonic() - self._vendors[0] < self._vendor_ttl
            ):
                return self._vendors[1]
            vendors = [v for v in await pms.list_vendors() if v.active]
            self._vendors = (self._monotonic(), vendors)
            return vendors


async def load_parties(conn: Connection, party_ids: Sequence[uuid.UUID]) -> list[PartyRecord]:
    """Parties with their contact points and occupancies, in the order given."""
    if not party_ids:
        return []
    ids = list(dict.fromkeys(party_ids))
    party_rows = await conn.fetch(
        "SELECT id, portfolio_id, kind, display_name, external_ref FROM parties "
        "WHERE id = ANY($1::uuid[])",
        ids,
    )
    contact_rows = await conn.fetch(
        "SELECT party_id, kind, address FROM contact_points WHERE party_id = ANY($1::uuid[]) "
        "ORDER BY created_at, address",
        ids,
    )
    occupancy_rows = await conn.fetch(
        """
        SELECT party_id, lease_ref, unit_ref, property_ref, unit_label, property_label, status
        FROM occupancies WHERE party_id = ANY($1::uuid[])
        ORDER BY (status = 'active') DESC, starts_on DESC NULLS LAST, lease_ref
        """,
        ids,
    )
    by_id: dict[uuid.UUID, Any] = {r["id"]: r for r in party_rows}
    out: list[PartyRecord] = []
    for pid in ids:
        row = by_id.get(pid)
        if row is None:
            continue
        out.append(
            PartyRecord(
                id=pid,
                portfolio_id=row["portfolio_id"],
                kind=PartyKind(row["kind"]),
                display_name=row["display_name"],
                external_ref=row["external_ref"],
                phones=tuple(
                    c["address"]
                    for c in contact_rows
                    if c["party_id"] == pid and c["kind"] == "phone"
                ),
                emails=tuple(
                    c["address"]
                    for c in contact_rows
                    if c["party_id"] == pid and c["kind"] == "email"
                ),
                occupancies=tuple(
                    Occupancy(
                        lease_ref=o["lease_ref"],
                        unit_ref=o["unit_ref"],
                        property_ref=o["property_ref"],
                        unit_label=o["unit_label"],
                        property_label=o["property_label"],
                        status=o["status"],
                    )
                    for o in occupancy_rows
                    if o["party_id"] == pid
                ),
            )
        )
    return out


async def _upsert_party(
    conn: Connection,
    portfolio_id: uuid.UUID,
    kind: PartyKind,
    display_name: str,
    ref: ExternalRef,
    now: Any,
) -> uuid.UUID:
    pid = await conn.fetchval(
        """
        INSERT INTO parties (id, portfolio_id, kind, display_name, external_ref, refreshed_at)
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (portfolio_id, external_ref) DO UPDATE
            SET display_name = EXCLUDED.display_name, kind = EXCLUDED.kind,
                refreshed_at = EXCLUDED.refreshed_at
        RETURNING id
        """,
        new_uuid7(),
        portfolio_id,
        kind.value,
        display_name or str(ref),
        str(ref),
        now,
    )
    return uuid.UUID(str(pid))


async def _upsert_contacts(
    conn: Connection,
    portfolio_id: uuid.UUID,
    party_id: uuid.UUID,
    phones: Iterable[str],
    emails: Iterable[str],
) -> None:
    points = [("phone", p) for p in phones if normalize_phone(p) == p] + [
        ("email", e2) for e in emails if (e2 := normalize_email(e)) is not None
    ]
    for kind, address in points:
        await conn.execute(
            """
            INSERT INTO contact_points (portfolio_id, kind, address, party_id, source, verified)
            VALUES ($1, $2, $3, $4, 'pms', true)
            ON CONFLICT (portfolio_id, kind, address, party_id) DO NOTHING
            """,
            portfolio_id,
            kind,
            address,
            party_id,
        )


def _unit_label(unit: UnitRecord | None, ref: ExternalRef) -> str:
    return unit.unit_number if unit is not None and unit.unit_number else ref.id


def _property_label(prop: PropertyRecord | None, unit: UnitRecord | None, ref: ExternalRef) -> str:
    parts: list[str] = []
    if prop is not None and prop.name:
        parts.append(prop.name)
    address = (unit.address if unit is not None else None) or (prop.address if prop else None)
    if address is not None and address.line1 and address.line1 not in parts:
        parts.append(address.line1)
    return ", ".join(parts) or ref.id


async def _replace_occupancies(
    conn: Connection,
    party_id: uuid.UUID,
    leases: Sequence[LeaseRecord],
    units: dict[ExternalRef, UnitRecord],
    properties: dict[ExternalRef, PropertyRecord],
    now: Any,
) -> None:
    keep: list[str] = []
    for lease in leases:
        unit = units.get(lease.unit_ref)
        prop = properties.get(lease.property_ref)
        keep.append(f"{lease.ref}|{lease.unit_ref}")
        await conn.execute(
            """
            INSERT INTO occupancies (party_id, lease_ref, unit_ref, property_ref, unit_label,
                                     property_label, status, starts_on, ends_on, refreshed_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (party_id, lease_ref, unit_ref) DO UPDATE
                SET property_ref = EXCLUDED.property_ref, unit_label = EXCLUDED.unit_label,
                    property_label = EXCLUDED.property_label, status = EXCLUDED.status,
                    starts_on = EXCLUDED.starts_on, ends_on = EXCLUDED.ends_on,
                    refreshed_at = EXCLUDED.refreshed_at
            """,
            party_id,
            str(lease.ref),
            str(lease.unit_ref),
            str(lease.property_ref),
            _unit_label(unit, lease.unit_ref),
            _property_label(prop, unit, lease.property_ref),
            lease.status.value,
            lease.starts_on,
            lease.ends_on,
            now,
        )
    await conn.execute(
        """
        DELETE FROM occupancies
        WHERE party_id = $1 AND NOT ((lease_ref || '|' || unit_ref) = ANY($2::text[]))
        """,
        party_id,
        keep,
    )


def _unknown(method: str) -> IdentityResolution:
    return IdentityResolution(
        status=ResolutionStatus.UNKNOWN, party=None, candidates=(), occupancy=None, method=method
    )


def _classify(parties: Sequence[PartyRecord], method: str) -> IdentityResolution:
    if not parties:
        return _unknown(method)
    # A former tenant who shared a number with a current one should not make every call
    # from it ambiguous: prefer vendors/staff and tenants with an active occupancy.
    relevant = [
        p for p in parties if p.kind is not PartyKind.TENANT or p.active_occupancies
    ] or list(parties)
    if len(relevant) > 1:
        return IdentityResolution(
            status=ResolutionStatus.AMBIGUOUS,
            party=None,
            candidates=tuple(relevant),
            occupancy=None,
            method=method,
        )
    party = relevant[0]
    active = party.active_occupancies
    if len(active) > 1:
        return IdentityResolution(
            status=ResolutionStatus.AMBIGUOUS,
            party=party,
            candidates=(party,),
            occupancy=None,
            method=method,
        )
    return IdentityResolution(
        status=ResolutionStatus.RESOLVED,
        party=party,
        candidates=(party,),
        occupancy=active[0] if active else None,
        method=method,
    )


async def party_by_id(db: Database, party_id: uuid.UUID) -> PartyRecord:
    async with db.acquire() as conn:
        parties = await load_parties(conn, [party_id])
    if not parties:
        raise NotFound(f"party {party_id} does not exist")
    return parties[0]


__all__ = [
    "PgIdentityResolver",
    "load_parties",
    "normalize_address",
    "normalize_email",
    "normalize_phone",
    "party_by_id",
]
