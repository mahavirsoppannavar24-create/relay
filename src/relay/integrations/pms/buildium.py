"""Buildium Open API adapter (``PropertyManagementSystem``).

Request and response shapes follow the published OpenAPI 3.0.4 document (developer.buildium.com):

* Auth: ``x-buildium-client-id`` / ``x-buildium-client-secret`` headers on every request.
* Rate limit: "10 concurrent requests per second"; a violation returns ``429`` and the
  documented remedy is to retry after ~200 ms. Enforced client-side with at most 10
  requests in flight and at most 10 request starts in any 1 s window per adapter instance
  (one per process; several processes sharing one API key must divide the budget).
* Query strings are limited to 4096 characters (longer ones fail with ``500``); requests are
  checked before they are sent.
* Lists page with ``limit`` (max 1000) / ``offset``; the total is in ``X-Total-Count``.
  Paging sorts on ``Id`` because the docs require a unique sort key for stable pages.
* ``PUT`` replaces the whole resource ("any field not included ... will be set to either an
  empty string or null"), so updates read the resource first and send every writable field.

Records used:

======================  ===============================================================
tenants                 ``GET /v1/leases/tenants`` (filters ``phone``, ``email`` are
                        *contains* matches), ``GET /v1/leases/tenants/{id}``
leases                  ``Leases`` embedded in the tenant record
units / properties      ``GET /v1/rentals/units/{id}``, ``GET /v1/rentals/{id}``
vendors                 ``GET /v1/vendors``, ``GET /v1/vendors/{id}``
service requests        resident requests: ``GET/POST /v1/tasks/residentrequests``,
                        ``GET/PUT /v1/tasks/residentrequests/{id}``
work orders             ``GET/POST /v1/workorders``, ``GET/PUT /v1/workorders/{id}``
======================  ===============================================================

Idempotency: Buildium accepts no idempotency keys. Creates append ``[relay:<marker>]`` to
the description (resident request ``Description`` / work order ``WorkDetails``) and first
search recently updated records of the same unit / task for that token, so a retry after a
crash between "created" and "recorded" returns the existing record.
"""

from __future__ import annotations

import asyncio
import collections
import random
import re
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, timedelta
from typing import Any
from urllib.parse import urlencode

import httpx

from relay.config.settings import BuildiumSettings
from relay.domain.enums import Severity
from relay.domain.errors import (
    ConfigurationError,
    InvalidInput,
    NotFound,
    ProviderError,
    RateLimited,
)
from relay.domain.refs import ExternalRef
from relay.integrations.httpclient import HttpTimeouts, ProviderHttp, create_client
from relay.integrations.pms.protocol import (
    LeaseRecord,
    LeaseStatus,
    OpenWorkItem,
    PostalAddress,
    PropertyRecord,
    ServiceRequestDraft,
    TenantRecord,
    UnitRecord,
    VendorRecord,
    WorkOrderDraft,
    WorkStatus,
    WorkUpdate,
)
from relay.observability import names
from relay.observability.instruments import latency_histogram, tracer

SYSTEM = "buildium"
_ID_SEGMENT = re.compile(r"/\d+(?=/|$)")
MAX_QUERY_CHARS = 4096
MAX_LIMIT = 1000
TITLE_MAX = 127
DESCRIPTION_MAX = 65_500
WORK_DETAILS_MAX = 65_535
OPEN_TASK_STATUSES = ("New", "InProgress", "Deferred")

KIND_TENANT = "tenant"
KIND_LEASE = "lease"
KIND_UNIT = "unit"
KIND_PROPERTY = "property"
KIND_VENDOR = "vendor"
KIND_RESIDENT_REQUEST = "resident_request"
KIND_WORK_ORDER = "work_order"

_TO_BUILDIUM_STATUS = {
    WorkStatus.NEW: "New",
    WorkStatus.IN_PROGRESS: "InProgress",
    WorkStatus.COMPLETED: "Completed",
    # Buildium has no "cancelled" task status; Closed is the terminal non-completed state.
    WorkStatus.CANCELLED: "Closed",
}
_FROM_BUILDIUM_STATUS = {
    "New": WorkStatus.NEW,
    "InProgress": WorkStatus.IN_PROGRESS,
    "Deferred": WorkStatus.IN_PROGRESS,
    "Completed": WorkStatus.COMPLETED,
    "Closed": WorkStatus.COMPLETED,
}
_PRIORITY = {Severity.ROUTINE: "Normal", Severity.URGENT: "High", Severity.EMERGENCY: "High"}
_LEASE_STATUS = {
    "Active": LeaseStatus.ACTIVE,
    "Future": LeaseStatus.FUTURE,
    "Past": LeaseStatus.PAST,
}
_MARKER_SAFE = re.compile(r"^[^\[\]\s]{1,200}$")


def marker_token(marker: str) -> str:
    if not _MARKER_SAFE.match(marker):
        raise InvalidInput("idempotency marker must be 1-200 non-space characters without brackets")
    return f"[relay:{marker}]"


def _with_marker(text: str, token: str, limit: int) -> str:
    suffix = f"\n\n{token}"
    room = limit - len(suffix)
    if room < 0:
        raise InvalidInput("idempotency marker does not fit the field")
    return text[:room] + suffix


# ---------------------------------------------------------------------------------------
# Client-side rate limiting


class RequestLimiter:
    """At most ``max_concurrent`` requests in flight and ``rate`` starts per ``per_s``.

    Starts are recorded in a sliding window; a caller that would exceed the window waits
    until the oldest start leaves it. Waiters are served in arrival order (the reservation
    lock is held while waiting). ``monotonic``/``sleep`` are injectable for tests.
    """

    def __init__(
        self,
        *,
        rate: int = 10,
        per_s: float = 1.0,
        max_concurrent: int = 10,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._rate = rate
        self._per = per_s
        self._sem = asyncio.Semaphore(max_concurrent)
        self._lock = asyncio.Lock()
        self._starts: collections.deque[float] = collections.deque()
        self._monotonic = monotonic
        self._sleep = sleep

    async def _reserve(self) -> None:
        async with self._lock:
            while True:
                now = self._monotonic()
                while self._starts and now - self._starts[0] >= self._per:
                    self._starts.popleft()
                if len(self._starts) < self._rate:
                    self._starts.append(now)
                    return
                await self._sleep(self._starts[0] + self._per - now)

    @asynccontextmanager
    async def slot(self) -> AsyncIterator[None]:
        async with self._sem:
            await self._reserve()
            yield


# ---------------------------------------------------------------------------------------
# Mapping helpers


def to_e164(raw: str | None, default_country_code: str = "1") -> str | None:
    """Normalise a free-form phone number as stored in Buildium (``(123) 123-1234``,
    ``123.123.1234 x12``, ``+44 20 ...``). Returns ``None`` when it cannot be normalised."""
    if not raw:
        return None
    main = re.split(r"(?i)\s*(?:x|ext\.?|extension)\s*\d+\s*$", raw.strip())[0]
    digits = re.sub(r"\D", "", main)
    if main.lstrip().startswith("+"):
        candidate = "+" + digits
    elif main.lstrip().startswith("00") and len(digits) > 4:
        candidate = "+" + digits[2:]
    elif default_country_code == "1" and len(digits) == 10:
        candidate = "+1" + digits
    elif digits.startswith(default_country_code) and len(digits) in (11, 12, 13):
        candidate = "+" + digits
    else:
        return None
    return candidate if re.fullmatch(r"\+[1-9]\d{6,14}", candidate) else None


def _address(data: Any) -> PostalAddress | None:
    if not isinstance(data, dict) or not data.get("AddressLine1"):
        return None
    line2 = " ".join(str(data[k]) for k in ("AddressLine2", "AddressLine3") if data.get(k))
    return PostalAddress(
        line1=str(data.get("AddressLine1") or ""),
        line2=line2,
        city=str(data.get("City") or ""),
        state=str(data.get("State") or ""),
        postal_code=str(data.get("PostalCode") or ""),
        country=str(data.get("Country") or ""),
    )


def _date(value: Any) -> date | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        return date.fromisoformat(value[:10])
    except ValueError:
        return None


def _datetime(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _phones(numbers: Any, cc: str) -> tuple[str, ...]:
    out: list[str] = []
    if isinstance(numbers, list):
        for entry in numbers:
            if isinstance(entry, dict):
                e164 = to_e164(entry.get("Number"), cc)
                if e164 and e164 not in out:
                    out.append(e164)
    return tuple(out)


def _ref(kind: str, value: Any) -> ExternalRef:
    return ExternalRef(SYSTEM, kind, str(value))


def _require(ref: ExternalRef, *kinds: str) -> int:
    if ref.system != SYSTEM or ref.kind not in kinds:
        raise InvalidInput(f"{ref} is not a Buildium {'/'.join(kinds)} reference")
    try:
        return int(ref.id)
    except ValueError:
        raise InvalidInput(f"{ref} does not carry a numeric Buildium id") from None


def _buildium_error(response: httpx.Response) -> tuple[str | None, str]:
    try:
        data = response.json()
    except ValueError:
        return None, response.text[:200]
    if not isinstance(data, dict):
        return None, str(data)
    parts = [str(data.get("UserMessage") or "")]
    errors = data.get("Errors")
    if isinstance(errors, list):
        parts += [f"{e.get('Key')}: {e.get('Value')}" for e in errors if isinstance(e, dict)]
    code = data.get("ErrorCode")
    return (str(code) if code else None), "; ".join(p for p in parts if p)


# ---------------------------------------------------------------------------------------
# Adapter


class BuildiumPMS:
    def __init__(
        self,
        *,
        client_id: str,
        client_secret: str,
        base_url: str = "https://api.buildium.com",
        timeouts: HttpTimeouts | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        limiter: RequestLimiter | None = None,
        rate_limit_retries: int = 5,
        page_size: int = 200,
        max_pages: int = 50,
        marker_lookback: timedelta = timedelta(days=30),
        default_country_code: str = "1",
        rng: random.Random | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        today: Callable[[], date] = lambda: datetime.now(UTC).date(),
    ) -> None:
        client = create_client(
            timeouts=timeouts or HttpTimeouts(read=30.0),
            base_url=base_url,
            headers={
                "x-buildium-client-id": client_id,
                "x-buildium-client-secret": client_secret,
                "Accept": "application/json",
            },
            transport=transport,
            max_connections=10,
        )
        self._http = ProviderHttp(
            SYSTEM, client, secrets=[client_secret], error_parser=_buildium_error
        )
        self._limiter = limiter or RequestLimiter()
        self._retries = rate_limit_retries
        self._page_size = min(page_size, MAX_LIMIT)
        self._max_pages = max_pages
        self._lookback = marker_lookback
        self._cc = default_country_code
        self._rng = rng or random.Random()  # noqa: S311 - retry jitter, not security
        self._sleep = sleep
        self._today = today

    @classmethod
    def from_settings(cls, settings: BuildiumSettings, **kwargs: Any) -> BuildiumPMS:
        problems = []
        if not settings.client_id:
            problems.append("missing RELAY_BUILDIUM__CLIENT_ID")
        if settings.client_secret is None:
            problems.append("missing RELAY_BUILDIUM__CLIENT_SECRET")
        if problems:
            raise ConfigurationError("pms.buildium", problems)
        assert settings.client_id is not None
        assert settings.client_secret is not None
        return cls(
            client_id=settings.client_id,
            client_secret=settings.client_secret.get_secret_value(),
            base_url=settings.base_url,
            **kwargs,
        )

    @property
    def system(self) -> str:
        return SYSTEM

    async def aclose(self) -> None:
        await self._http.client.aclose()

    # -------------------------------------------------------------- transport

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        json: Any = None,
        expected: Sequence[int] = (200,),
        not_found: str | None = None,
    ) -> httpx.Response:
        query = urlencode(params or {}, doseq=True)
        if len(query) > MAX_QUERY_CHARS:
            raise InvalidInput(
                f"Buildium query string would be {len(query)} characters (max {MAX_QUERY_CHARS})"
            )
        url = f"{path}?{query}" if query else path
        # The operation is the path template (ids replaced) so metrics stay low-cardinality
        # and no resident identifiers reach traces.
        operation = f"{method} {_ID_SEGMENT.sub('/{id}', path)}"
        attrs = {names.ATTR_PROVIDER: "buildium", names.ATTR_OPERATION: operation}
        began = time.monotonic()
        outcome = "error"
        with tracer().start_as_current_span(names.SPAN_PMS_CALL, attributes=attrs) as span:
            try:
                response = await self._send(method, url, json, expected, not_found)
            except NotFound:
                outcome = "not_found"
                raise
            except RateLimited:
                outcome = "rate_limited"
                raise
            else:
                outcome = "ok"
                return response
            finally:
                span.set_attribute(names.ATTR_OUTCOME, outcome)
                latency_histogram(names.M_PMS_CALL).record(
                    (time.monotonic() - began) * 1000, {**attrs, names.ATTR_OUTCOME: outcome}
                )

    async def _send(
        self,
        method: str,
        url: str,
        json: Any,
        expected: Sequence[int],
        not_found: str | None,
    ) -> httpx.Response:
        attempt = 0
        while True:
            try:
                async with self._limiter.slot():
                    return await self._http.request(method, url, json=json, expected=expected)
            except RateLimited as exc:
                # 429 means the request was refused, not processed: safe to repeat for POST too.
                if attempt >= self._retries:
                    raise
                base = 0.2 * (2**attempt)
                delay = max(exc.retry_after_s or 0.0, base * self._rng.uniform(0.8, 1.2))
                attempt += 1
                await self._sleep(min(delay, 5.0))
            except ProviderError as exc:
                if exc.status == 404 and not_found is not None:
                    raise NotFound(not_found) from exc
                raise

    async def _get(self, path: str, *, not_found: str | None = None, **params: Any) -> Any:
        response = await self._request("GET", path, params=params, not_found=not_found)
        return response.json()

    async def _paginate(
        self, path: str, params: Mapping[str, Any]
    ) -> AsyncIterator[dict[str, Any]]:
        offset = 0
        for _ in range(self._max_pages):
            page_params = {
                **params,
                "orderby": "Id asc",
                "limit": self._page_size,
                "offset": offset,
            }
            response = await self._request("GET", path, params=page_params)
            items = response.json()
            if not isinstance(items, list):
                raise ProviderError(SYSTEM, f"GET {path}: expected a JSON array")
            for item in items:
                if isinstance(item, dict):
                    yield item
            offset += len(items)
            total_header = response.headers.get("x-total-count")
            total = int(total_header) if total_header and total_header.isdigit() else None
            if len(items) < self._page_size or (total is not None and offset >= total):
                return
        raise ProviderError(
            SYSTEM,
            f"GET {path}: more than {self._max_pages} pages; narrow the query",
            retryable=False,
        )

    # -------------------------------------------------------------- people and places

    def _tenant(self, data: dict[str, Any]) -> TenantRecord:
        emails = tuple(
            str(e).strip().lower() for e in (data.get("Email"), data.get("AlternateEmail")) if e
        )
        lease_ids: list[str] = []
        for lease in data.get("Leases") or []:
            if isinstance(lease, dict) and lease.get("Id") is not None:
                lease_ids.append(str(lease["Id"]))
        for membership in data.get("UserLeases") or []:
            if isinstance(membership, dict) and membership.get("LeaseId") is not None:
                lease_ids.append(str(membership["LeaseId"]))
        return TenantRecord(
            ref=_ref(KIND_TENANT, data["Id"]),
            first_name=str(data.get("FirstName") or ""),
            last_name=str(data.get("LastName") or ""),
            phones=_phones(data.get("PhoneNumbers"), self._cc),
            emails=emails,
            lease_refs=tuple(_ref(KIND_LEASE, i) for i in dict.fromkeys(lease_ids)),
        )

    async def find_tenants(
        self, *, phone: str | None = None, email: str | None = None
    ) -> Sequence[TenantRecord]:
        """Tenants whose phone (E.164 after normalisation) and/or e-mail match exactly.

        Buildium's ``phone`` filter is a substring match on the number as typed, which may
        be formatted (``(555) 555-1234``). The query therefore filters by the last four
        digits -- contiguous in every common format -- and matches exactly after
        normalisation. Cost: one page per ~200 tenants sharing those four digits; with
        ``email`` the filter is the full address.
        """
        if not phone and not email:
            raise InvalidInput("find_tenants needs a phone number or an e-mail address")
        wanted_phone = to_e164(phone, self._cc) if phone else None
        if phone and wanted_phone is None:
            raise InvalidInput("phone must be a valid phone number")
        wanted_email = email.strip().lower() if email else None
        if wanted_phone:
            params: dict[str, Any] = {"phone": re.sub(r"\D", "", wanted_phone)[-4:]}
        else:
            assert wanted_email is not None
            params = {"email": wanted_email}
        found: dict[str, TenantRecord] = {}
        async for data in self._paginate("/v1/leases/tenants", params):
            record = self._tenant(data)
            if wanted_phone and wanted_phone not in record.phones:
                continue
            if wanted_email and wanted_email not in record.emails:
                continue
            found[record.ref.id] = record
        return list(found.values())

    async def leases_for_tenant(self, tenant_ref: ExternalRef) -> Sequence[LeaseRecord]:
        tenant_id = _require(tenant_ref, KIND_TENANT)
        data = await self._get(f"/v1/leases/tenants/{tenant_id}", not_found=str(tenant_ref))
        leases: list[LeaseRecord] = []
        for lease in data.get("Leases") or []:
            if not isinstance(lease, dict) or lease.get("Id") is None:
                continue
            tenants = [t.get("Id") for t in lease.get("Tenants") or [] if isinstance(t, dict)]
            tenants += [
                t.get("Id") for t in lease.get("CurrentTenants") or [] if isinstance(t, dict)
            ]
            leases.append(
                LeaseRecord(
                    ref=_ref(KIND_LEASE, lease["Id"]),
                    unit_ref=_ref(KIND_UNIT, lease.get("UnitId")),
                    property_ref=_ref(KIND_PROPERTY, lease.get("PropertyId")),
                    tenant_refs=tuple(
                        _ref(KIND_TENANT, t) for t in dict.fromkeys(tenants) if t is not None
                    ),
                    status=_LEASE_STATUS.get(str(lease.get("LeaseStatus")), LeaseStatus.PAST),
                    starts_on=_date(lease.get("LeaseFromDate")),
                    ends_on=_date(lease.get("LeaseToDate")),
                )
            )
        return leases

    async def get_unit(self, unit_ref: ExternalRef) -> UnitRecord:
        unit_id = _require(unit_ref, KIND_UNIT)
        data = await self._get(f"/v1/rentals/units/{unit_id}", not_found=str(unit_ref))
        return UnitRecord(
            ref=_ref(KIND_UNIT, data["Id"]),
            property_ref=_ref(KIND_PROPERTY, data.get("PropertyId")),
            unit_number=str(data.get("UnitNumber") or ""),
            address=_address(data.get("Address")),
        )

    async def get_property(self, property_ref: ExternalRef) -> PropertyRecord:
        property_id = _require(property_ref, KIND_PROPERTY)
        data = await self._get(f"/v1/rentals/{property_id}", not_found=str(property_ref))
        return PropertyRecord(
            ref=_ref(KIND_PROPERTY, data["Id"]),
            name=str(data.get("Name") or ""),
            address=_address(data.get("Address")),
        )

    def _vendor(self, data: dict[str, Any]) -> VendorRecord:
        if data.get("IsCompany"):
            name = str(data.get("CompanyName") or "")
        else:
            name = f"{data.get('FirstName') or ''} {data.get('LastName') or ''}".strip()
        category = data.get("Category")
        categories = (
            (str(category["Name"]),) if isinstance(category, dict) and category.get("Name") else ()
        )
        insurance = data.get("VendorInsurance")
        expires = _date(insurance.get("ExpirationDate")) if isinstance(insurance, dict) else None
        emails = tuple(
            str(e).strip().lower()
            for e in (data.get("PrimaryEmail"), data.get("AlternateEmail"))
            if e
        )
        return VendorRecord(
            ref=_ref(KIND_VENDOR, data["Id"]),
            display_name=name,
            phones=_phones(data.get("PhoneNumbers"), self._cc),
            emails=emails,
            categories=categories,
            active=bool(data.get("IsActive", False)),
            insurance_expires_on=expires,
        )

    async def get_vendor(self, vendor_ref: ExternalRef) -> VendorRecord:
        vendor_id = _require(vendor_ref, KIND_VENDOR)
        return self._vendor(await self._get(f"/v1/vendors/{vendor_id}", not_found=str(vendor_ref)))

    async def list_vendors(self) -> Sequence[VendorRecord]:
        return [self._vendor(v) async for v in self._paginate("/v1/vendors", {})]

    # -------------------------------------------------------------- work

    def _lookback_from(self) -> str:
        return (self._today() - self._lookback).isoformat()

    async def open_work_for_unit(self, unit_ref: ExternalRef) -> Sequence[OpenWorkItem]:
        unit_id = _require(unit_ref, KIND_UNIT)
        params = {"unitid": unit_id, "statuses": list(OPEN_TASK_STATUSES)}
        items: list[OpenWorkItem] = []
        async for task in self._paginate("/v1/tasks/residentrequests", params):
            raw = str(task.get("TaskStatus") or "")
            items.append(
                OpenWorkItem(
                    ref=_ref(KIND_RESIDENT_REQUEST, task["Id"]),
                    title=str(task.get("Title") or ""),
                    status=_FROM_BUILDIUM_STATUS.get(raw, WorkStatus.IN_PROGRESS),
                    created_at=_datetime(task.get("CreatedDateTime")),
                    extra={"buildium_status": raw, "priority": str(task.get("Priority") or "")},
                )
            )
        async for order in self._paginate("/v1/workorders", params):
            raw = str(order.get("Status") or "")
            order_task = order.get("Task")
            extra = {"buildium_status": raw, "vendor_id": str(order.get("VendorId") or "")}
            if isinstance(order_task, dict) and order_task.get("Id") is not None:
                extra["task_id"] = str(order_task["Id"])
            items.append(
                OpenWorkItem(
                    ref=_ref(KIND_WORK_ORDER, order["Id"]),
                    title=str(order.get("Title") or ""),
                    status=_FROM_BUILDIUM_STATUS.get(raw, WorkStatus.IN_PROGRESS),
                    created_at=None,
                    extra=extra,
                )
            )
        return items

    async def _resolve_lease_id(self, tenant_id: int, unit_id: int) -> int:
        data = await self._get(
            f"/v1/leases/tenants/{tenant_id}", not_found=f"buildium:tenant:{tenant_id}"
        )
        candidates = [
            lease
            for lease in data.get("Leases") or []
            if isinstance(lease, dict) and lease.get("UnitId") == unit_id
        ]
        for status in ("Active", "Future"):
            for lease in candidates:
                if lease.get("LeaseStatus") == status:
                    return int(lease["Id"])
        raise InvalidInput(
            f"tenant {tenant_id} has no active or future lease on unit {unit_id}; "
            "Buildium resident requests must reference the requesting tenant's lease"
        )

    async def create_service_request(self, draft: ServiceRequestDraft) -> ExternalRef:
        unit_id = _require(draft.unit_ref, KIND_UNIT)
        if draft.tenant_ref is None:
            raise InvalidInput(
                "Buildium resident requests require the requesting tenant (tenant_ref)"
            )
        tenant_id = _require(draft.tenant_ref, KIND_TENANT)
        token = marker_token(draft.idempotency_marker)

        params = {"unitid": unit_id, "lastupdatedfrom": self._lookback_from()}
        async for task in self._paginate("/v1/tasks/residentrequests", params):
            if token in str(task.get("Description") or ""):
                return _ref(KIND_RESIDENT_REQUEST, task["Id"])

        lease_id = await self._resolve_lease_id(tenant_id, unit_id)
        description = (
            f"{draft.description.strip()}\n\n"
            f"Category: {draft.category.value}. Severity: {draft.severity.value}."
        )
        body = {
            "Title": draft.title.strip()[:TITLE_MAX] or "Maintenance request",
            "Description": _with_marker(description, token, DESCRIPTION_MAX),
            "UnitAgreementId": lease_id,
            "RequestedByEntityId": tenant_id,
            "TaskStatus": "New",
            "Priority": _PRIORITY[draft.severity],
            "IsEntryPermittedByResident": draft.permission_to_enter,
        }
        response = await self._request(
            "POST", "/v1/tasks/residentrequests", json=body, expected=(200, 201)
        )
        return _ref(KIND_RESIDENT_REQUEST, response.json()["Id"])

    async def create_work_order(self, draft: WorkOrderDraft) -> ExternalRef:
        task_id = _require(draft.service_request_ref, KIND_RESIDENT_REQUEST)
        vendor_id = _require(draft.vendor_ref, KIND_VENDOR)
        token = marker_token(draft.idempotency_marker)

        params = {"taskids": [task_id], "lastupdatedfrom": self._lookback_from()}
        async for order in self._paginate("/v1/workorders", params):
            if token in str(order.get("WorkDetails") or ""):
                return _ref(KIND_WORK_ORDER, order["Id"])

        task = await self._get(
            f"/v1/tasks/residentrequests/{task_id}", not_found=str(draft.service_request_ref)
        )
        permitted = task.get("IsEntryPermittedByResident")
        entry = "Yes" if permitted is True else "No" if permitted is False else "Unknown"
        lines = [draft.description.strip()]
        if draft.scheduled_start is not None:
            lines.append(f"Scheduled start: {draft.scheduled_start.isoformat()}")
        if draft.not_to_exceed_cents is not None:
            dollars, cents = divmod(draft.not_to_exceed_cents, 100)
            lines.append(f"Not to exceed: {dollars}.{cents:02d}")
        body = {
            "TaskId": task_id,
            "VendorId": vendor_id,
            "Title": draft.title.strip()[:TITLE_MAX] or None,
            "WorkDetails": _with_marker("\n".join(lines), token, WORK_DETAILS_MAX),
            "EntryAllowed": entry,
        }
        response = await self._request("POST", "/v1/workorders", json=body, expected=(200, 201))
        return _ref(KIND_WORK_ORDER, response.json()["Id"])

    async def _put_resident_request(
        self, task_id: int, update: WorkUpdate, *, not_found: str
    ) -> None:
        current = await self._get(f"/v1/tasks/residentrequests/{task_id}", not_found=not_found)
        category = current.get("Category") if isinstance(current.get("Category"), dict) else None
        sub = (
            category.get("SubCategory")
            if category and isinstance(category.get("SubCategory"), dict)
            else None
        )
        due = current.get("DueDate")
        if update.scheduled_start is not None:
            due = update.scheduled_start.date().isoformat()
        body = {
            "Title": current.get("Title") or "Maintenance request",
            "Message": update.note,
            "CategoryId": category.get("Id") if category else None,
            "SubCategoryId": sub.get("Id") if sub else None,
            "AssignedToUserId": current.get("AssignedToUserId"),
            "TaskStatus": _TO_BUILDIUM_STATUS[update.status]
            if update.status is not None
            else current.get("TaskStatus") or "New",
            "Priority": current.get("Priority") or "Normal",
            "DueDate": due[:10] if isinstance(due, str) else None,
        }
        await self._request(
            "PUT", f"/v1/tasks/residentrequests/{task_id}", json=body, expected=(200,)
        )

    async def update_service_request(self, ref: ExternalRef, update: WorkUpdate) -> None:
        task_id = _require(ref, KIND_RESIDENT_REQUEST)
        if update.vendor_ref is not None:
            raise InvalidInput("a vendor is assigned on the work order, not the resident request")
        await self._put_resident_request(task_id, update, not_found=str(ref))

    async def update_work_order(self, ref: ExternalRef, update: WorkUpdate) -> None:
        order_id = _require(ref, KIND_WORK_ORDER)
        current = await self._get(f"/v1/workorders/{order_id}", not_found=str(ref))
        if update.vendor_ref is not None:
            vendor_id = _require(update.vendor_ref, KIND_VENDOR)
            body = {
                "Title": current.get("Title"),
                "WorkDetails": current.get("WorkDetails"),
                "InvoiceNumber": current.get("InvoiceNumber"),
                "ChargeableTo": current.get("ChargeableTo"),
                "EntryAllowed": current.get("EntryAllowed") or "Unknown",
                "EntryNotes": current.get("EntryNotes"),
                "VendorId": vendor_id,
                "VendorNotes": current.get("VendorNotes"),
                "EntryContactIds": [
                    c["Id"]
                    for c in current.get("EntryContacts") or []
                    if isinstance(c, dict) and "Id" in c
                ],
                "LineItems": [
                    {
                        "GlAccountId": li.get("GlAccountId"),
                        "Quantity": li.get("Quantity"),
                        "Memo": li.get("Memo"),
                        "UnitPrice": li.get("UnitPrice"),
                    }
                    for li in current.get("LineItems") or []
                    if isinstance(li, dict)
                ],
            }
            await self._request("PUT", f"/v1/workorders/{order_id}", json=body, expected=(200,))
        if update.status is None and update.note is None and update.scheduled_start is None:
            return
        # Work order status, schedule and history live on the associated task.
        task = current.get("Task") if isinstance(current.get("Task"), dict) else None
        if not task or task.get("Id") is None:
            raise InvalidInput(f"{ref} has no associated task to carry status or notes")
        if task.get("Type") != "ResidentRequest":
            raise InvalidInput(
                f"{ref} belongs to a {task.get('Type')} task; only resident requests are managed"
            )
        await self._put_resident_request(
            int(task["Id"]),
            WorkUpdate(
                status=update.status, note=update.note, scheduled_start=update.scheduled_start
            ),
            not_found=f"buildium:{KIND_RESIDENT_REQUEST}:{task['Id']}",
        )
