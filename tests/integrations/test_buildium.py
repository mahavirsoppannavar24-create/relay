"""Buildium adapter contract tests.

``FakeBuildium`` is a test double serving fixtures shaped by the published OpenAPI schemas
(TenantMessage, LeaseMessage, RentalUnitMessage, RentalMessage, VendorMessage,
ResidentRequestTaskMessage, WorkOrderMessage) and implementing the documented list
semantics: ``limit``/``offset`` paging with ``X-Total-Count`` and *contains* filters. It is
not a recording of the live API.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import random
from collections.abc import Callable
from datetime import UTC, date, datetime
from typing import Any

import httpx
import pytest

from relay.domain.enums import IssueCategory, Severity
from relay.domain.errors import InvalidInput, NotFound, RateLimited
from relay.domain.refs import ExternalRef
from relay.integrations.pms.buildium import BuildiumPMS, RequestLimiter, marker_token, to_e164
from relay.integrations.pms.protocol import (
    LeaseStatus,
    PropertyManagementSystem,
    ServiceRequestDraft,
    WorkOrderDraft,
    WorkStatus,
    WorkUpdate,
)
from relay.observability import names
from tests.testkit.telemetry import recorder

SECRET = "buildium-fixture-secret"


def ref(kind: str, value: int) -> ExternalRef:
    return ExternalRef("buildium", kind, str(value))


def tenant(
    tid: int, first: str, phones: list[str], email: str, leases: list[dict[str, Any]]
) -> dict[str, Any]:
    return {
        "Id": tid,
        "FirstName": first,
        "LastName": "Tenant",
        "Email": email,
        "AlternateEmail": None,
        "PhoneNumbers": [{"Number": n, "Type": "Cell"} for n in phones],
        "Leases": leases,
        "UserLeases": [
            {"UserLeaseId": 9000 + lease["Id"], "LeaseId": lease["Id"]} for lease in leases
        ],
    }


def lease(lid: int, unit: int, status: str, tenants: list[int]) -> dict[str, Any]:
    return {
        "Id": lid,
        "PropertyId": 77,
        "UnitId": unit,
        "UnitNumber": "3",
        "LeaseFromDate": "2026-01-01",
        "LeaseToDate": "2026-12-31",
        "LeaseType": "Fixed",
        "LeaseStatus": status,
        "Tenants": [{"Id": t, "Status": "Current", "MoveInDate": "2026-01-01"} for t in tenants],
        "CurrentTenants": [],
    }


class FakeBuildium:
    """Test double of the Buildium endpoints the adapter uses."""

    def __init__(self) -> None:
        self.tenants = [
            tenant(
                1, "Ana", ["(555) 555-0100"], "Ana@Example.org", [lease(501, 3001, "Active", [1])]
            ),
            tenant(2, "Ben", ["555.777.0100 x12"], "ben@example.org", []),
            tenant(
                3,
                "Cy",
                ["+1 555 555 0100", "(555) 555-2222"],
                "cy@example.org",
                [lease(502, 3002, "Past", [3])],
            ),
            tenant(4, "Di", ["(555) 555-9999"], "di@example.org", []),
        ]
        self.resident_requests: list[dict[str, Any]] = []
        self.work_orders: list[dict[str, Any]] = []
        self.requests: list[httpx.Request] = []
        self.rate_limited = 0  # respond 429 this many times first
        self.next_id = 7000

    def _page(self, items: list[dict[str, Any]], request: httpx.Request) -> httpx.Response:
        limit = int(request.url.params.get("limit", "50"))
        offset = int(request.url.params.get("offset", "0"))
        return httpx.Response(
            200, json=items[offset : offset + limit], headers={"X-Total-Count": str(len(items))}
        )

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        assert request.headers["x-buildium-client-id"] == "client-1"
        assert request.headers["x-buildium-client-secret"] == SECRET
        if self.rate_limited:
            self.rate_limited -= 1
            return httpx.Response(429)
        path, params, method = request.url.path, request.url.params, request.method
        if method == "GET" and path == "/v1/leases/tenants":
            items = self.tenants
            if "phone" in params:
                items = [
                    t
                    for t in items
                    if any(params["phone"] in p["Number"] for p in t["PhoneNumbers"])
                ]
            if "email" in params:
                items = [t for t in items if params["email"].lower() in (t["Email"] or "").lower()]
            return self._page(items, request)
        if method == "GET" and path.startswith("/v1/leases/tenants/"):
            tid = int(path.rsplit("/", 1)[1])
            for t in self.tenants:
                if t["Id"] == tid:
                    return httpx.Response(200, json=t)
            return httpx.Response(404, json={"UserMessage": "Not found", "Errors": []})
        if method == "GET" and path == "/v1/rentals/units/3001":
            return httpx.Response(
                200,
                json={
                    "Id": 3001,
                    "PropertyId": 77,
                    "UnitNumber": "3",
                    "Address": {
                        "AddressLine1": "12 Elm St",
                        "AddressLine2": "Unit 3",
                        "City": "Springfield",
                        "State": "IL",
                        "PostalCode": "62701",
                        "Country": "UnitedStates",
                    },
                },
            )
        if method == "GET" and path.startswith("/v1/rentals/units/"):
            return httpx.Response(404, json={"UserMessage": "Resource not found"})
        if method == "GET" and path == "/v1/rentals/77":
            return httpx.Response(
                200, json={"Id": 77, "Name": "Elm Court", "Address": {"AddressLine1": "12 Elm St"}}
            )
        if method == "GET" and path.startswith("/v1/vendors"):
            vendors = [
                {
                    "Id": 2001,
                    "IsCompany": True,
                    "IsActive": True,
                    "CompanyName": "Pipe Pros",
                    "PrimaryEmail": "Jobs@PipePros.example",
                    "PhoneNumbers": [{"Number": "(555) 555-3000", "Type": "Office"}],
                    "Category": {"Id": 5, "Name": "Plumbing"},
                    "VendorInsurance": {"ExpirationDate": "2027-03-01T00:00:00"},
                },
                {
                    "Id": 2002,
                    "IsCompany": False,
                    "IsActive": False,
                    "FirstName": "Sam",
                    "LastName": "Sparks",
                    "PhoneNumbers": None,
                    "Category": None,
                },
            ]
            if path == "/v1/vendors":
                return self._page(vendors, request)
            return httpx.Response(200, json=vendors[0])
        if path == "/v1/tasks/residentrequests":
            if method == "POST":
                body = json.loads(request.content)
                created = {
                    "Id": self._id(),
                    "Title": body["Title"],
                    "Description": body["Description"],
                    "UnitId": 3001,
                    "TaskStatus": body["TaskStatus"],
                    "Priority": body["Priority"],
                    "IsEntryPermittedByResident": body.get("IsEntryPermittedByResident"),
                }
                self.resident_requests.append(created)
                return httpx.Response(201, json=created)
            items = [t for t in self.resident_requests if str(t["UnitId"]) == params.get("unitid")]
            if "statuses" in params:
                items = [t for t in items if t["TaskStatus"] in params.get_list("statuses")]
            return self._page(items, request)
        if path.startswith("/v1/tasks/residentrequests/"):
            tid = int(path.rsplit("/", 1)[1])
            task = next((t for t in self.resident_requests if t["Id"] == tid), None)
            if task is None:
                return httpx.Response(404, json={})
            if method == "PUT":
                task.update(json.loads(request.content))
            return httpx.Response(200, json=task)
        if path == "/v1/workorders":
            if method == "POST":
                body = json.loads(request.content)
                created = {
                    **body,
                    "Id": self._id(),
                    "Status": "New",
                    "Task": {"Id": body["TaskId"], "Type": "ResidentRequest"},
                    "UnitId": 3001,
                }
                self.work_orders.append(created)
                return httpx.Response(201, json=created)
            items = self.work_orders
            if "taskids" in params:
                items = [w for w in items if str(w["Task"]["Id"]) in params.get_list("taskids")]
            if "unitid" in params:
                items = [w for w in items if str(w["UnitId"]) == params["unitid"]]
            return self._page(items, request)
        if path.startswith("/v1/workorders/"):
            wid = int(path.rsplit("/", 1)[1])
            order = next((w for w in self.work_orders if w["Id"] == wid), None)
            if order is None:
                return httpx.Response(404, json={})
            if method == "PUT":
                order.update(json.loads(request.content))
            return httpx.Response(200, json=order)
        return httpx.Response(500, json={"UserMessage": f"unexpected {method} {path}"})

    def _id(self) -> int:
        self.next_id += 1
        return self.next_id

    def calls(self, method: str, path: str) -> list[httpx.Request]:
        return [r for r in self.requests if r.method == method and r.url.path == path]


@pytest.fixture
def fake() -> FakeBuildium:
    return FakeBuildium()


def pms(fake: FakeBuildium, **kwargs: Any) -> BuildiumPMS:
    sleeps: list[float] = kwargs.pop("sleeps", [])

    async def record_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    return BuildiumPMS(
        client_id="client-1",
        client_secret=SECRET,
        transport=httpx.MockTransport(fake.handler),
        rng=random.Random(3),
        sleep=record_sleep,
        today=lambda: date(2026, 12, 10),
        **kwargs,
    )


def test_satisfies_pms_protocol(fake: FakeBuildium) -> None:
    adapter: PropertyManagementSystem = pms(fake)
    assert adapter.system == "buildium"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("(555) 555-0100", "+15555550100"),
        ("555.555.0100 x12", "+15555550100"),
        ("+1 555 555 0100", "+15555550100"),
        ("1-555-555-0100", "+15555550100"),
        ("+44 20 7946 0958", "+442079460958"),
        ("0100", None),
        ("", None),
    ],
)
def test_phone_normalisation(raw: str, expected: str | None) -> None:
    assert to_e164(raw) == expected


async def test_find_tenants_by_phone_pages_and_matches_exactly(fake: FakeBuildium) -> None:
    found = await pms(fake, page_size=2).find_tenants(phone="+15555550100")
    assert sorted(t.ref.id for t in found) == ["1", "3"]  # Ben's number differs; Di lacks 0100
    ana = next(t for t in found if t.ref.id == "1")
    assert (ana.display_name, ana.phones, ana.emails) == (
        "Ana Tenant",
        ("+15555550100",),
        ("ana@example.org",),
    )
    assert ana.lease_refs == (ref("lease", 501),)
    calls = fake.calls("GET", "/v1/leases/tenants")
    assert [
        (c.url.params["phone"], c.url.params["offset"], c.url.params["limit"]) for c in calls
    ] == [
        ("0100", "0", "2"),
        ("0100", "2", "2"),
    ]
    assert all(c.url.params["orderby"] == "Id asc" for c in calls)


async def test_find_tenants_by_email_is_exact(fake: FakeBuildium) -> None:
    found = await pms(fake).find_tenants(email="ANA@example.org")
    assert [t.ref.id for t in found] == ["1"]
    with pytest.raises(InvalidInput):
        await pms(fake).find_tenants()


async def test_leases_units_properties_vendors(fake: FakeBuildium) -> None:
    adapter = pms(fake)
    [lease_record] = await adapter.leases_for_tenant(ref("tenant", 1))
    assert lease_record.ref == ref("lease", 501)
    assert (lease_record.unit_ref, lease_record.property_ref) == (
        ref("unit", 3001),
        ref("property", 77),
    )
    assert lease_record.status is LeaseStatus.ACTIVE
    assert lease_record.tenant_refs == (ref("tenant", 1),)
    assert (lease_record.starts_on, lease_record.ends_on) == (date(2026, 1, 1), date(2026, 12, 31))

    unit = await adapter.get_unit(ref("unit", 3001))
    assert unit.unit_number == "3"
    assert unit.address is not None
    assert unit.address.line2 == "Unit 3"
    prop = await adapter.get_property(ref("property", 77))
    assert prop.name == "Elm Court"

    vendors = await adapter.list_vendors()
    assert [(v.display_name, v.active, v.categories) for v in vendors] == [
        ("Pipe Pros", True, ("Plumbing",)),
        ("Sam Sparks", False, ()),
    ]
    assert vendors[0].phones == ("+15555553000",)
    assert vendors[0].insurance_expires_on == date(2027, 3, 1)
    assert (await adapter.get_vendor(ref("vendor", 2001))).emails == ("jobs@pipepros.example",)

    with pytest.raises(NotFound):
        await adapter.get_unit(ref("unit", 9))
    with pytest.raises(InvalidInput):
        await adapter.get_unit(ExternalRef("other", "unit", "1"))


async def test_rate_limited_requests_are_retried_with_jitter(fake: FakeBuildium) -> None:
    sleeps: list[float] = []
    fake.rate_limited = 2
    prop = await pms(fake, sleeps=sleeps).get_property(ref("property", 77))
    assert prop.name == "Elm Court"
    assert len(sleeps) == 2
    assert 0.16 <= sleeps[0] <= 0.24
    assert 0.32 <= sleeps[1] <= 0.48

    fake.rate_limited = 10
    with pytest.raises(RateLimited):
        await pms(fake, rate_limit_retries=3).get_property(ref("property", 77))


async def test_query_string_limit_is_enforced_before_sending(fake: FakeBuildium) -> None:
    with pytest.raises(InvalidInput, match="4096"):
        await pms(fake).find_tenants(email="a" * 5000 + "@example.org")
    assert fake.requests == []


def draft(marker: str = "req-1/sr") -> ServiceRequestDraft:
    return ServiceRequestDraft(
        unit_ref=ref("unit", 3001),
        property_ref=ref("property", 77),
        tenant_ref=ref("tenant", 1),
        title="Kitchen sink leaking " * 10,
        description="Water pooling under the kitchen sink.",
        category=IssueCategory.WATER_LEAK,
        severity=Severity.URGENT,
        permission_to_enter=True,
        idempotency_marker=marker,
    )


async def test_create_service_request_body_and_marker_dedupe(fake: FakeBuildium) -> None:
    adapter = pms(fake)
    created = await adapter.create_service_request(draft())
    [post] = fake.calls("POST", "/v1/tasks/residentrequests")
    body = json.loads(post.content)
    assert set(body) == {
        "Title",
        "Description",
        "UnitAgreementId",
        "RequestedByEntityId",
        "TaskStatus",
        "Priority",
        "IsEntryPermittedByResident",
    }
    assert len(body["Title"]) == 127
    assert body["Description"].endswith("\n\n[relay:req-1/sr]")
    assert "Category: water_leak. Severity: urgent." in body["Description"]
    assert (body["UnitAgreementId"], body["RequestedByEntityId"]) == (501, 1)
    assert (body["TaskStatus"], body["Priority"], body["IsEntryPermittedByResident"]) == (
        "New",
        "High",
        True,
    )

    # A retry (e.g. after a crash before the id was recorded) finds the marker; no second POST.
    again = await adapter.create_service_request(draft())
    assert again == created
    assert len(fake.calls("POST", "/v1/tasks/residentrequests")) == 1
    search = fake.calls("GET", "/v1/tasks/residentrequests")[-1]
    assert (search.url.params["unitid"], search.url.params["lastupdatedfrom"]) == (
        "3001",
        "2026-11-10",
    )

    # A different marker is a different request.
    assert await adapter.create_service_request(draft("req-2/sr")) != created


async def test_create_service_request_needs_tenant_lease_on_unit(fake: FakeBuildium) -> None:
    adapter = pms(fake)
    no_tenant = dataclasses.replace(draft(), tenant_ref=None)
    with pytest.raises(InvalidInput, match="tenant"):
        await adapter.create_service_request(no_tenant)
    d = draft()
    past_only = ServiceRequestDraft(
        unit_ref=ref("unit", 3002),
        property_ref=d.property_ref,
        tenant_ref=ref("tenant", 3),
        title="t",
        description="d",
        category=d.category,
        severity=d.severity,
        permission_to_enter=None,
        idempotency_marker="m2",
    )
    with pytest.raises(InvalidInput, match="active or future lease"):
        await adapter.create_service_request(past_only)
    assert fake.calls("POST", "/v1/tasks/residentrequests") == []
    with pytest.raises(InvalidInput):
        marker_token("has space")


async def test_create_work_order_and_dedupe(fake: FakeBuildium) -> None:
    adapter = pms(fake)
    sr = await adapter.create_service_request(draft())
    wo_draft = WorkOrderDraft(
        service_request_ref=sr,
        vendor_ref=ref("vendor", 2001),
        title="Repair sink drain",
        description="Replace P-trap.",
        scheduled_start=datetime(2026, 12, 11, 14, 0, tzinfo=UTC),
        not_to_exceed_cents=45_050,
        idempotency_marker="req-1/wo/1",
    )
    wo = await adapter.create_work_order(wo_draft)
    [post] = fake.calls("POST", "/v1/workorders")
    body = json.loads(post.content)
    assert set(body) == {"TaskId", "VendorId", "Title", "WorkDetails", "EntryAllowed"}
    assert (body["TaskId"], body["VendorId"], body["EntryAllowed"]) == (int(sr.id), 2001, "Yes")
    assert "Not to exceed: 450.50" in body["WorkDetails"]
    assert "Scheduled start: 2026-12-11T14:00:00+00:00" in body["WorkDetails"]
    assert body["WorkDetails"].endswith("[relay:req-1/wo/1]")

    assert await adapter.create_work_order(wo_draft) == wo
    assert len(fake.calls("POST", "/v1/workorders")) == 1
    search = fake.calls("GET", "/v1/workorders")[-1]
    assert search.url.params.get_list("taskids") == [sr.id]

    open_items = await adapter.open_work_for_unit(ref("unit", 3001))
    assert {i.ref for i in open_items} == {sr, wo}
    assert all(i.status is WorkStatus.NEW for i in open_items)


async def test_updates_read_then_replace_every_field(fake: FakeBuildium) -> None:
    adapter = pms(fake)
    sr = await adapter.create_service_request(draft())
    task = fake.resident_requests[0]
    task.update(
        {
            "Category": {"Id": 12, "Name": "Plumbing", "SubCategory": {"Id": 13, "Name": "Leak"}},
            "AssignedToUserId": 44,
            "DueDate": "2026-12-20",
            "Priority": "High",
        }
    )

    await adapter.update_service_request(
        sr, WorkUpdate(status=WorkStatus.IN_PROGRESS, note="Vendor booked")
    )
    put = json.loads(fake.calls("PUT", f"/v1/tasks/residentrequests/{sr.id}")[-1].content)
    assert put == {
        "Title": task["Title"],
        "Message": "Vendor booked",
        "CategoryId": 12,
        "SubCategoryId": 13,
        "AssignedToUserId": 44,
        "TaskStatus": "InProgress",
        "Priority": "High",
        "DueDate": "2026-12-20",
    }
    with pytest.raises(InvalidInput):
        await adapter.update_service_request(sr, WorkUpdate(vendor_ref=ref("vendor", 2002)))

    wo = await adapter.create_work_order(
        WorkOrderDraft(sr, ref("vendor", 2001), "Fix", "Fix it", None, None, "wo-x")
    )
    order = fake.work_orders[0]
    order.update(
        {
            "EntryContacts": [{"Id": 1, "Resources": []}],
            "LineItems": [{"GlAccountId": 9, "Quantity": 1, "Memo": "Part", "UnitPrice": 20.0}],
            "VendorNotes": "Call first",
        }
    )
    await adapter.update_work_order(
        wo,
        WorkUpdate(
            status=WorkStatus.CANCELLED,
            vendor_ref=ref("vendor", 2002),
            scheduled_start=datetime(2026, 12, 12, 9, tzinfo=UTC),
        ),
    )
    wo_put = json.loads(fake.calls("PUT", f"/v1/workorders/{wo.id}")[-1].content)
    assert wo_put["VendorId"] == 2002
    assert wo_put["EntryContactIds"] == [1]
    assert wo_put["LineItems"] == [
        {"GlAccountId": 9, "Quantity": 1, "Memo": "Part", "UnitPrice": 20.0}
    ]
    assert (wo_put["VendorNotes"], wo_put["EntryAllowed"]) == ("Call first", "Yes")
    task_put = json.loads(fake.calls("PUT", f"/v1/tasks/residentrequests/{sr.id}")[-1].content)
    assert (task_put["TaskStatus"], task_put["DueDate"]) == ("Closed", "2026-12-12")


# ------------------------------------------------------------------ client-side limiter


class VirtualTime:
    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.now += max(0.0, seconds)
        await asyncio.sleep(0)


async def test_limiter_caps_request_starts_per_second() -> None:
    vt = VirtualTime()
    limiter = RequestLimiter(
        rate=10, per_s=1.0, max_concurrent=10, monotonic=vt.monotonic, sleep=vt.sleep
    )
    starts: list[float] = []

    async def one() -> None:
        async with limiter.slot():
            starts.append(vt.now)

    await asyncio.gather(*(one() for _ in range(35)))
    assert len(starts) == 35
    for t in starts:
        assert sum(1 for s in starts if t <= s < t + 1.0) <= 10
    assert max(starts) == pytest.approx(3.0)


async def test_limiter_caps_concurrency() -> None:
    limiter = RequestLimiter(rate=1000, per_s=1.0, max_concurrent=10)
    in_flight = 0
    peak = 0
    release = asyncio.Event()

    async def one() -> None:
        nonlocal in_flight, peak
        async with limiter.slot():
            in_flight += 1
            peak = max(peak, in_flight)
            await release.wait()
            in_flight -= 1

    tasks = [asyncio.create_task(one()) for _ in range(25)]
    for _ in range(20):
        await asyncio.sleep(0)
    assert in_flight == 10
    release.set()
    await asyncio.gather(*tasks)
    assert peak == 10


async def test_adapter_requests_go_through_the_limiter(fake: FakeBuildium) -> None:
    vt = VirtualTime()
    limiter = RequestLimiter(
        rate=10, per_s=1.0, max_concurrent=10, monotonic=vt.monotonic, sleep=vt.sleep
    )
    stamps: list[float] = []
    original: Callable[[httpx.Request], httpx.Response] = fake.handler

    def stamped(request: httpx.Request) -> httpx.Response:
        stamps.append(vt.now)
        return original(request)

    fake.handler = stamped  # type: ignore[method-assign]
    adapter = pms(fake, limiter=limiter)
    await asyncio.gather(*(adapter.get_property(ref("property", 77)) for _ in range(25)))
    assert len(stamps) == 25
    assert max(stamps) == pytest.approx(2.0)


async def test_every_request_is_traced_and_timed_without_identifiers(fake: FakeBuildium) -> None:
    rec = recorder()
    adapter = pms(fake)
    before = rec.count(names.M_PMS_CALL, **{names.ATTR_OUTCOME: "not_found"})
    await adapter.get_unit(ref("unit", 3001))
    with pytest.raises(NotFound):
        await adapter.get_unit(ref("unit", 999))
    spans = [s for s in rec.spans(names.SPAN_PMS_CALL) if s.attributes]
    operations = {str(s.attributes.get(names.ATTR_OPERATION)) for s in spans if s.attributes}
    assert any(op.startswith("GET ") and "{id}" in op for op in operations)
    assert not any("3001" in op or "999" in op for op in operations)
    outcomes = {s.attributes.get(names.ATTR_OUTCOME) for s in spans if s.attributes}
    assert {"ok", "not_found"} <= outcomes
    assert rec.count(names.M_PMS_CALL, **{names.ATTR_OUTCOME: "not_found"}) == before + 1
