"""Identity resolution against a fake PMS: cache, staleness, ambiguity and narrowing,
vendors, and number reassignment."""

from __future__ import annotations

from datetime import date, timedelta

import pytest

from relay.conversations.identity import PgIdentityResolver, normalize_email, normalize_phone
from relay.conversations.protocols import ResolutionStatus
from relay.domain.enums import ContactKind, PartyKind
from relay.domain.refs import ExternalRef
from relay.integrations.pms.protocol import (
    LeaseRecord,
    LeaseStatus,
    PostalAddress,
    PropertyRecord,
    TenantRecord,
    UnitRecord,
    VendorRecord,
)
from relay.storage.db import Database
from tests.conversations.support import FakePMS, FixedClock, Seeded

PHONE = "+15555550120"
ELM = ExternalRef("pms", "property", "100")
OAK = ExternalRef("pms", "property", "200")


def tenant(n: int, first: str, last: str, phone: str = PHONE) -> TenantRecord:
    return TenantRecord(ExternalRef("pms", "tenant", str(n)), first, last, (phone,), ())


def lease(n: int, tenant_n: int, unit: str, prop: ExternalRef, status: LeaseStatus) -> LeaseRecord:
    return LeaseRecord(
        ref=ExternalRef("pms", "lease", str(n)),
        unit_ref=ExternalRef("pms", "unit", unit),
        property_ref=prop,
        tenant_refs=(ExternalRef("pms", "tenant", str(tenant_n)),),
        status=status,
        starts_on=date(2026, 1, 1),
        ends_on=None,
    )


def pms_with_units() -> FakePMS:
    pms = FakePMS()
    pms.properties = {
        ELM: PropertyRecord(ELM, "Elm Court", PostalAddress("120 Elm Street")),
        OAK: PropertyRecord(OAK, "Oak Terrace", PostalAddress("9 Oak Avenue")),
    }
    for unit, prop, number in (("41", ELM, "4B"), ("42", ELM, "5A"), ("91", OAK, "12")):
        ref = ExternalRef("pms", "unit", unit)
        pms.units[ref] = UnitRecord(ref, prop, number, None)
    return pms


def resolver(db: Database, pms: FakePMS | None, clock: FixedClock) -> PgIdentityResolver:
    return PgIdentityResolver(db, pms, timedelta(hours=12), clock=clock)


pytestmark = pytest.mark.postgres


async def test_pms_result_is_cached_and_reused_until_refresh_interval(
    db: Database, seeded: Seeded, clock: FixedClock
) -> None:
    pms = pms_with_units()
    pms.tenants = [tenant(1, "Ana", "Ruiz")]
    pms.leases = {pms.tenants[0].ref: [lease(1, 1, "41", ELM, LeaseStatus.ACTIVE)]}
    ids = resolver(db, pms, clock)

    first = await ids.resolve(
        portfolio_id=seeded.portfolio_id, kind=ContactKind.PHONE, address="+1 555 555 0120"
    )
    assert first.status is ResolutionStatus.RESOLVED
    assert first.method == "phone:pms"
    assert first.party is not None
    assert first.party.display_name == "Ana Ruiz"
    assert first.occupancy is not None
    assert (first.occupancy.unit_label, first.occupancy.property_label) == (
        "4B",
        "Elm Court, 120 Elm Street",
    )

    calls = len(pms.calls)
    clock.advance(timedelta(hours=1))
    second = await ids.resolve(
        portfolio_id=seeded.portfolio_id, kind=ContactKind.PHONE, address=PHONE
    )
    assert second.method == "phone:cache"
    assert second.party == first.party
    assert len(pms.calls) == calls, "a fresh cache entry must not query the PMS"


async def test_unreachable_pms_falls_back_to_stale_cache(
    db: Database, seeded: Seeded, clock: FixedClock
) -> None:
    pms = pms_with_units()
    pms.tenants = [tenant(1, "Ana", "Ruiz")]
    pms.leases = {pms.tenants[0].ref: [lease(1, 1, "41", ELM, LeaseStatus.ACTIVE)]}
    ids = resolver(db, pms, clock)
    await ids.resolve(portfolio_id=seeded.portfolio_id, kind=ContactKind.PHONE, address=PHONE)

    clock.advance(timedelta(days=2))
    pms.available = False
    stale = await ids.resolve(
        portfolio_id=seeded.portfolio_id, kind=ContactKind.PHONE, address=PHONE
    )
    assert stale.status is ResolutionStatus.RESOLVED
    assert stale.stale is True
    assert stale.party is not None
    assert stale.party.display_name == "Ana Ruiz"

    unknown = await ids.resolve(
        portfolio_id=seeded.portfolio_id, kind=ContactKind.PHONE, address="+15555550999"
    )
    assert unknown.status is ResolutionStatus.UNKNOWN
    assert unknown.method == "phone:pms_unavailable"


async def test_unknown_and_invalid_addresses(
    db: Database, seeded: Seeded, clock: FixedClock
) -> None:
    pms = pms_with_units()
    ids = resolver(db, pms, clock)
    unknown = await ids.resolve(
        portfolio_id=seeded.portfolio_id, kind=ContactKind.PHONE, address=PHONE
    )
    assert unknown.status is ResolutionStatus.UNKNOWN
    assert unknown.method == "phone:pms"
    invalid = await ids.resolve(
        portfolio_id=seeded.portfolio_id, kind=ContactKind.PHONE, address="5550120"
    )
    assert (invalid.status, invalid.method) == (ResolutionStatus.UNKNOWN, "phone:invalid_address")
    assert pms.calls == ["find_tenants", "list_vendors"]


async def test_ambiguous_units_then_narrow_by_unit_never_widens(
    db: Database, seeded: Seeded, clock: FixedClock
) -> None:
    pms = pms_with_units()
    pms.tenants = [tenant(1, "Ana", "Ruiz")]
    pms.leases = {
        pms.tenants[0].ref: [
            lease(1, 1, "41", ELM, LeaseStatus.ACTIVE),
            lease(2, 1, "91", OAK, LeaseStatus.ACTIVE),
            lease(3, 1, "42", ELM, LeaseStatus.PAST),
        ]
    }
    ids = resolver(db, pms, clock)
    res = await ids.resolve(portfolio_id=seeded.portfolio_id, kind=ContactKind.PHONE, address=PHONE)
    assert res.status is ResolutionStatus.AMBIGUOUS
    assert res.party is not None
    assert res.occupancy is None

    unchanged = await ids.narrow(res, stated="it's the kitchen sink")
    assert unchanged is res
    # The past lease (5A) is not an option even though the caller names it.
    assert await ids.narrow(res, stated="unit 5A") is res

    by_unit = await ids.narrow(res, stated="I'm in apartment 4b")
    assert by_unit.status is ResolutionStatus.RESOLVED
    assert by_unit.occupancy is not None
    assert by_unit.occupancy.unit_label == "4B"
    assert by_unit.method == "stated_unit"

    by_street = await ids.narrow(res, stated="the one on Oak")
    assert by_street.occupancy is not None
    assert by_street.occupancy.unit_label == "12"
    # Narrowing a resolved result is a no-op.
    assert await ids.narrow(by_street, stated="unit 4B") is by_street


async def test_shared_number_is_ambiguous_and_narrows_by_name(
    db: Database, seeded: Seeded, clock: FixedClock
) -> None:
    pms = pms_with_units()
    pms.tenants = [tenant(1, "Ana", "Ruiz"), tenant(2, "Ben", "Okafor"), tenant(3, "Old", "Tenant")]
    pms.leases = {
        pms.tenants[0].ref: [lease(1, 1, "41", ELM, LeaseStatus.ACTIVE)],
        pms.tenants[1].ref: [lease(2, 2, "42", ELM, LeaseStatus.ACTIVE)],
        pms.tenants[2].ref: [lease(3, 3, "91", OAK, LeaseStatus.PAST)],
    }
    ids = resolver(db, pms, clock)
    res = await ids.resolve(portfolio_id=seeded.portfolio_id, kind=ContactKind.PHONE, address=PHONE)
    assert res.status is ResolutionStatus.AMBIGUOUS
    # The former tenant is not a candidate while current ones share the number.
    assert sorted(p.display_name for p in res.candidates) == ["Ana Ruiz", "Ben Okafor"]
    narrowed = await ids.narrow(res, stated="This is Ben")
    assert narrowed.status is ResolutionStatus.RESOLVED
    assert narrowed.party is not None
    assert narrowed.party.display_name == "Ben Okafor"
    assert narrowed.occupancy is not None
    assert narrowed.occupancy.unit_label == "5A"


async def test_vendor_resolved_by_phone_with_cached_vendor_list(
    db: Database, seeded: Seeded, clock: FixedClock
) -> None:
    pms = pms_with_units()
    vendor_phone = "+15555550177"
    pms.vendors = [
        VendorRecord(ExternalRef("pms", "vendor", "2001"), "Rapid Plumbing", (vendor_phone,),
                     (), ("Plumbing",), True),
        VendorRecord(ExternalRef("pms", "vendor", "2002"), "Gone Inc", ("+15555550178",), (),
                     ("Plumbing",), False),
    ]  # fmt: skip
    ids = PgIdentityResolver(db, pms, timedelta(seconds=0), clock=clock)
    res = await ids.resolve(
        portfolio_id=seeded.portfolio_id, kind=ContactKind.PHONE, address=vendor_phone
    )
    assert res.status is ResolutionStatus.RESOLVED
    assert res.party is not None
    assert res.party.kind is PartyKind.VENDOR
    assert res.party.external_ref == "pms:vendor:2001"
    clock.advance(timedelta(minutes=1))
    inactive = await ids.resolve(
        portfolio_id=seeded.portfolio_id, kind=ContactKind.PHONE, address="+15555550178"
    )
    assert inactive.status is ResolutionStatus.UNKNOWN
    assert pms.calls.count("list_vendors") == 1


async def test_reassigned_number_stops_resolving_to_previous_tenant(
    db: Database, seeded: Seeded, clock: FixedClock
) -> None:
    pms = pms_with_units()
    pms.tenants = [tenant(1, "Ana", "Ruiz")]
    pms.leases = {pms.tenants[0].ref: [lease(1, 1, "41", ELM, LeaseStatus.ACTIVE)]}
    ids = resolver(db, pms, clock)
    await ids.resolve(portfolio_id=seeded.portfolio_id, kind=ContactKind.PHONE, address=PHONE)

    clock.advance(timedelta(days=1))
    pms.tenants = [tenant(2, "Ben", "Okafor")]
    pms.leases = {pms.tenants[0].ref: [lease(2, 2, "42", ELM, LeaseStatus.ACTIVE)]}
    res = await ids.resolve(portfolio_id=seeded.portfolio_id, kind=ContactKind.PHONE, address=PHONE)
    assert res.status is ResolutionStatus.RESOLVED
    assert res.party is not None
    assert res.party.display_name == "Ben Okafor"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("+1 (555) 555-0100", "+15555550100"),
        ("tel:+15555550100", "+15555550100"),
        ("0044 20 7946 0000", "+442079460000"),
        ("555-555-0100", None),
        ("+0123", None),
        ("", None),
    ],
)
def test_normalize_phone(raw: str, expected: str | None) -> None:
    assert normalize_phone(raw) == expected


def test_normalize_phone_with_configured_country_code() -> None:
    assert normalize_phone("(555) 555-0100", default_country_code="1") == "+15555550100"
    assert normalize_phone("1 555 555 0100", default_country_code="1") == "+15555550100"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Ana Ruiz <Ana.Ruiz@Example.COM>", "ana.ruiz@example.com"),
        ("mailto:ops@example.com", "ops@example.com"),
        ("not an address", None),
    ],
)
def test_normalize_email(raw: str, expected: str | None) -> None:
    assert normalize_email(raw) == expected
