"""Closed vocabularies shared across components. Values are persisted; never rename one."""

from __future__ import annotations

from enum import StrEnum


class Channel(StrEnum):
    VOICE = "voice"
    SMS = "sms"
    EMAIL = "email"
    SYSTEM = "system"  # events produced by the platform itself (workflow notices, operator actions)


class ContactKind(StrEnum):
    PHONE = "phone"
    EMAIL = "email"


class PartyKind(StrEnum):
    TENANT = "tenant"
    VENDOR = "vendor"
    STAFF = "staff"


class ActorKind(StrEnum):
    TENANT = "tenant"
    VENDOR = "vendor"
    OPERATOR = "operator"  # authenticated human using the operator API
    ON_CALL = "on_call"  # paged human acting through a signed link or the operator API
    AGENT = "agent"  # the dialogue model acting through a tool call
    SYSTEM = "system"  # deterministic platform logic (timers, rules)


class Severity(StrEnum):
    """Ordered severity. Comparison follows declaration order, not string order.

    All four rich comparisons are defined explicitly: ``str`` already defines them, so
    ``functools.total_ordering`` would silently keep lexicographic ``>``/``>=``.
    """

    ROUTINE = "routine"
    URGENT = "urgent"
    EMERGENCY = "emergency"

    @property
    def rank(self) -> int:
        return _SEVERITY_RANK[self]

    def __lt__(self, other: object) -> bool:
        if not isinstance(other, Severity):
            return NotImplemented
        return self.rank < other.rank

    def __le__(self, other: object) -> bool:
        if not isinstance(other, Severity):
            return NotImplemented
        return self.rank <= other.rank

    def __gt__(self, other: object) -> bool:
        if not isinstance(other, Severity):
            return NotImplemented
        return self.rank > other.rank

    def __ge__(self, other: object) -> bool:
        if not isinstance(other, Severity):
            return NotImplemented
        return self.rank >= other.rank

    @classmethod
    def max(cls, *values: Severity | None) -> Severity:
        present = [v for v in values if v is not None]
        if not present:
            raise ValueError("Severity.max requires at least one value")
        return max(present, key=lambda s: s.rank)


_SEVERITY_RANK = {Severity.ROUTINE: 0, Severity.URGENT: 1, Severity.EMERGENCY: 2}


class IssueCategory(StrEnum):
    PLUMBING = "plumbing"
    WATER_LEAK = "water_leak"
    FLOODING = "flooding"
    ELECTRICAL = "electrical"
    ELECTRICAL_HAZARD = "electrical_hazard"
    HEATING = "heating"
    COOLING = "cooling"
    APPLIANCE = "appliance"
    GAS = "gas"
    FIRE_SMOKE = "fire_smoke"
    CARBON_MONOXIDE = "carbon_monoxide"
    STRUCTURAL = "structural"
    LOCKS_SECURITY = "locks_security"
    PEST = "pest"
    OTHER = "other"


class RequestStage(StrEnum):
    """Lifecycle stage of a maintenance request (the states of
    ``relay.workflows.maintenance.workflow``)."""

    INTAKE = "intake"
    TRIAGE = "triage"
    AWAITING_EMERGENCY_ACK = "awaiting_emergency_ack"
    AWAITING_APPROVAL = "awaiting_approval"
    SOURCING = "sourcing"
    AWAITING_MANUAL_ASSIGNMENT = "awaiting_manual_assignment"
    SCHEDULING = "scheduling"
    SCHEDULED = "scheduled"
    AWAITING_VERIFICATION = "awaiting_verification"
    CLOSED = "closed"
    CANCELLED = "cancelled"
    REJECTED = "rejected"
    MERGED = "merged"

    @property
    def is_terminal(self) -> bool:
        return self in _TERMINAL_STAGES


_TERMINAL_STAGES = frozenset(
    {RequestStage.CLOSED, RequestStage.CANCELLED, RequestStage.REJECTED, RequestStage.MERGED}
)


class Role(StrEnum):
    """Operator roles carried in OIDC token claims (claim name is configuration)."""

    VIEWER = "viewer"
    OPERATOR = "operator"
    APPROVER = "approver"
    ON_CALL = "on_call"
    ADMIN = "admin"


class OutboxChannel(StrEnum):
    SMS = "sms"
    EMAIL = "email"
    PAGE = "page"


class OutboxStatus(StrEnum):
    PENDING = "pending"
    IN_FLIGHT = "in_flight"
    UNKNOWN = "unknown"  # ambiguous send outcome; must be reconciled before any retry
    SENT = "sent"
    DELIVERED = "delivered"
    FAILED = "failed"  # provider reported permanent failure after acceptance
    DEAD = "dead"  # attempts exhausted or permanent error before acceptance
    CANCELLED = "cancelled"
