"""Property-management-system seam.

Relay treats the PMS as the system of record for people, leases, units, properties and
vendors, and mirrors maintenance requests into it as service requests / work orders so the
property manager's existing tooling stays authoritative for accounting and history.

Idempotency: few PMS APIs (Buildium's included) accept idempotency keys. Create operations
therefore take an ``idempotency_marker`` that the adapter embeds in the created record (for
Buildium, a trailing ``[relay:<marker>]`` token in the description) and searches for before
creating, and callers additionally guard creation with ``relay.storage.idempotency``. Both
layers are required: the marker survives a crash between "created" and "recorded locally";
the local record avoids a search on the common path.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from enum import StrEnum
from typing import Protocol

from relay.domain.enums import IssueCategory, Severity
from relay.domain.refs import ExternalRef


@dataclass(frozen=True, slots=True)
class PostalAddress:
    line1: str
    line2: str = ""
    city: str = ""
    state: str = ""
    postal_code: str = ""
    country: str = ""


@dataclass(frozen=True, slots=True)
class TenantRecord:
    ref: ExternalRef
    first_name: str
    last_name: str
    phones: tuple[str, ...]
    """E.164-normalized; numbers the adapter cannot normalize are omitted."""
    emails: tuple[str, ...]
    lease_refs: tuple[ExternalRef, ...] = ()

    @property
    def display_name(self) -> str:
        return f"{self.first_name} {self.last_name}".strip()


class LeaseStatus(StrEnum):
    ACTIVE = "active"
    FUTURE = "future"
    PAST = "past"


@dataclass(frozen=True, slots=True)
class LeaseRecord:
    ref: ExternalRef
    unit_ref: ExternalRef
    property_ref: ExternalRef
    tenant_refs: tuple[ExternalRef, ...]
    status: LeaseStatus
    starts_on: date | None
    ends_on: date | None


@dataclass(frozen=True, slots=True)
class UnitRecord:
    ref: ExternalRef
    property_ref: ExternalRef
    unit_number: str
    address: PostalAddress | None


@dataclass(frozen=True, slots=True)
class PropertyRecord:
    ref: ExternalRef
    name: str
    address: PostalAddress | None


@dataclass(frozen=True, slots=True)
class VendorRecord:
    ref: ExternalRef
    display_name: str
    phones: tuple[str, ...]
    emails: tuple[str, ...]
    categories: tuple[str, ...]
    """Vendor category names as the PMS records them (mapped to trades by policy)."""
    active: bool
    insurance_expires_on: date | None = None


@dataclass(frozen=True, slots=True)
class ServiceRequestDraft:
    """A tenant-originated request (Buildium: resident request task)."""

    unit_ref: ExternalRef
    property_ref: ExternalRef
    tenant_ref: ExternalRef | None
    title: str
    description: str
    category: IssueCategory
    severity: Severity
    permission_to_enter: bool | None
    idempotency_marker: str


@dataclass(frozen=True, slots=True)
class WorkOrderDraft:
    """A vendor job linked to a service request (Buildium: work order on the task)."""

    service_request_ref: ExternalRef
    vendor_ref: ExternalRef
    title: str
    description: str
    scheduled_start: datetime | None
    not_to_exceed_cents: int | None
    idempotency_marker: str


class WorkStatus(StrEnum):
    NEW = "new"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    CANCELLED = "cancelled"


@dataclass(frozen=True, slots=True)
class WorkUpdate:
    status: WorkStatus | None = None
    note: str | None = None
    scheduled_start: datetime | None = None
    vendor_ref: ExternalRef | None = None


@dataclass(frozen=True, slots=True)
class OpenWorkItem:
    ref: ExternalRef
    title: str
    status: WorkStatus
    created_at: datetime | None
    extra: dict[str, str] = field(default_factory=dict)


class PropertyManagementSystem(Protocol):
    """All methods raise ``ProviderError`` (with ``retryable``/``ambiguous`` set) on
    transport or provider failures and ``NotFound`` for unknown references."""

    @property
    def system(self) -> str: ...

    async def find_tenants(
        self, *, phone: str | None = None, email: str | None = None
    ) -> Sequence[TenantRecord]: ...

    async def leases_for_tenant(self, tenant_ref: ExternalRef) -> Sequence[LeaseRecord]: ...

    async def get_unit(self, unit_ref: ExternalRef) -> UnitRecord: ...

    async def get_property(self, property_ref: ExternalRef) -> PropertyRecord: ...

    async def get_vendor(self, vendor_ref: ExternalRef) -> VendorRecord: ...

    async def list_vendors(self) -> Sequence[VendorRecord]: ...

    async def open_work_for_unit(self, unit_ref: ExternalRef) -> Sequence[OpenWorkItem]:
        """Open service requests / work orders for a unit, including ones created outside
        Relay (used by duplicate detection)."""
        ...

    async def create_service_request(self, draft: ServiceRequestDraft) -> ExternalRef: ...

    async def create_work_order(self, draft: WorkOrderDraft) -> ExternalRef: ...

    async def update_service_request(self, ref: ExternalRef, update: WorkUpdate) -> None: ...

    async def update_work_order(self, ref: ExternalRef, update: WorkUpdate) -> None: ...
