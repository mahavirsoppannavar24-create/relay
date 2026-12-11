"""Schema of a portfolio's operational policy (YAML document, ``api_version: relay.policy/v1``).

Policy is customer data: emergency categories and guidance text, approval thresholds,
business hours, vendor preference lists, escalation chains. Nothing here has a
customer-specific default; every value an operator relies on is explicit in the document.

Validation happens in two layers:

1. field-level (types, ranges, formats) by the models below;
2. cross-reference checks (``Policy.cross_reference_violations``), e.g. every guidance key a
   rule names exists and every contact an escalation chain names is defined.

``relay.policy.loader`` runs both and reports *all* violations with document paths.
"""

from __future__ import annotations

import re
from datetime import date, time, timedelta
from enum import StrEnum
from itertools import pairwise
from typing import Annotated, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PlainSerializer,
    field_validator,
    model_validator,
)

from relay.domain.enums import IssueCategory, Role, Severity
from relay.domain.errors import PolicyViolation
from relay.policy.durations import format_duration, parse_duration

API_VERSION = "relay.policy/v1"

Duration = Annotated[
    timedelta,
    BeforeValidator(parse_duration),
    PlainSerializer(format_duration, return_type=str),
]

_E164 = re.compile(r"^\+[1-9]\d{6,14}$")
_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_IDENT = re.compile(r"^[a-z0-9][a-z0-9_\-]{0,62}$")
_RANGE = re.compile(r"^(\d{2}):(\d{2})-(\d{2}):(\d{2})$")


def _check_ident(value: str) -> str:
    if not _IDENT.match(value):
        raise ValueError("must be lowercase letters, digits, '-' or '_' (max 63 chars)")
    return value


def _check_timezone(value: str) -> str:
    try:
        ZoneInfo(value)
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise ValueError(f"unknown IANA time zone {value!r}") from exc
    return value


TimeZoneName = Annotated[str, BeforeValidator(_check_timezone)]


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, str_strip_whitespace=True)


class Weekday(StrEnum):
    MON = "mon"
    TUE = "tue"
    WED = "wed"
    THU = "thu"
    FRI = "fri"
    SAT = "sat"
    SUN = "sun"

    @property
    def iso_index(self) -> int:
        """ISO weekday number, Monday = 1."""
        return list(Weekday).index(self) + 1


class TimeRange(_Model):
    """Half-open local-time interval ``[start, end)`` within one day. Written ``"08:00-18:00"``.
    Overnight coverage is expressed as two ranges on consecutive days."""

    start: time
    end: time

    @model_validator(mode="before")
    @classmethod
    def _parse(cls, value: object) -> object:
        if isinstance(value, str):
            m = _RANGE.match(value.strip())
            if not m:
                raise ValueError(f"invalid time range {value!r}; expected 'HH:MM-HH:MM'")
            h1, m1, h2, m2 = (int(g) for g in m.groups())
            end = time.max if (h2, m2) == (24, 0) else time(h2, m2)
            return {"start": time(h1, m1), "end": end}
        return value

    @model_validator(mode="after")
    def _ordered(self) -> TimeRange:
        if not self.start < self.end:
            raise ValueError("time range start must be before end")
        return self


class BusinessHours(_Model):
    timezone: TimeZoneName
    weekly: dict[Weekday, list[TimeRange]]
    holidays: list[date] = Field(default_factory=list)

    @field_validator("weekly")
    @classmethod
    def _non_overlapping(
        cls, weekly: dict[Weekday, list[TimeRange]]
    ) -> dict[Weekday, list[TimeRange]]:
        for day, ranges in weekly.items():
            ordered = sorted(ranges, key=lambda r: r.start)
            for a, b in pairwise(ordered):
                if b.start < a.end:
                    raise ValueError(f"{day.value}: overlapping ranges")
        return weekly


class Contact(_Model):
    display_name: str = Field(min_length=1)
    sms: str | None = None
    email: str | None = None
    pager: bool = False
    """Page through the configured paging integration (generic webhook / PagerDuty)."""

    @field_validator("sms")
    @classmethod
    def _e164(cls, value: str | None) -> str | None:
        if value is not None and not _E164.match(value):
            raise ValueError("must be an E.164 phone number such as +15555550100")
        return value

    @field_validator("email")
    @classmethod
    def _email(cls, value: str | None) -> str | None:
        if value is not None and not _EMAIL.match(value):
            raise ValueError("must be an email address")
        return value.lower() if value else value

    @model_validator(mode="after")
    def _reachable(self) -> Contact:
        if not (self.sms or self.email or self.pager):
            raise ValueError("contact needs at least one of sms, email, pager")
        return self


class EscalationStep(_Model):
    contact: str
    after: Duration
    """Delay after the previous step (or after the chain starts, for the first step)."""


class Guidance(_Model):
    voice: str = Field(min_length=1)
    sms: str = Field(min_length=1)


class RuleCondition(_Model):
    months: list[Annotated[int, Field(ge=1, le=12)]] | None = None
    """Rule applies only when the property-local date falls in one of these months."""


class SafetyRule(_Model):
    id: str
    category: IssueCategory
    severity: Severity
    phrases: list[str] = Field(min_length=1)
    """Normalized-token phrases. ``word*`` matches any token starting with ``word``;
    ``...`` matches a gap of up to three tokens."""
    require_all: list[str] = Field(default_factory=list)
    when: RuleCondition | None = None
    guidance: str | None = None
    suppress_on_negation: bool = False
    """Off by default: for hazards, a false positive costs a page; a false negative can cost
    a life. Enable only for low-severity rules."""

    @field_validator("id")
    @classmethod
    def _id_format(cls, value: str) -> str:
        return _check_ident(value)


class SafetyPolicy(_Model):
    rules: list[SafetyRule] = Field(min_length=1)
    guidance: dict[str, Guidance]
    on_call_chain: list[EscalationStep] = Field(min_length=1)
    emergency_nte_cents: int = Field(ge=0)
    """Spend the acknowledging on-call human may authorise for an emergency dispatch."""


class CategoryPolicy(_Model):
    trade: str
    default_severity: Severity
    estimated_cost_cents: int = Field(ge=0)
    approval_required: bool = False


class TriagePolicy(_Model):
    categories: dict[IssueCategory, CategoryPolicy]
    llm_second_opinion: bool = True
    """When enabled and the dialogue model is configured, an LLM classification may raise
    (never lower) the deterministic severity."""


class SlaTargets(_Model):
    acknowledge_within: Duration
    schedule_within: Duration


class SlaPolicy(_Model):
    routine: SlaTargets
    urgent: SlaTargets
    emergency: SlaTargets
    escalation_chain: list[EscalationStep] = Field(min_length=1)

    def for_severity(self, severity: Severity) -> SlaTargets:
        return {
            Severity.ROUTINE: self.routine,
            Severity.URGENT: self.urgent,
            Severity.EMERGENCY: self.emergency,
        }[severity]


class ApproverRule(_Model):
    role: Role
    max_amount_cents: int | None = Field(default=None, ge=0)
    """``None`` means no upper limit for this role."""


class ApprovalPolicy(_Model):
    not_to_exceed_cents: int = Field(ge=0)
    property_not_to_exceed_cents: dict[str, int] = Field(default_factory=dict)
    """Overrides keyed by property external reference (``system:kind:id``)."""
    approvers: list[ApproverRule] = Field(min_length=1)
    notify_chain: list[EscalationStep] = Field(min_length=1)
    reminder_after: Duration

    def nte_for(self, property_ref: str | None) -> int:
        if property_ref is not None and property_ref in self.property_not_to_exceed_cents:
            return self.property_not_to_exceed_cents[property_ref]
        return self.not_to_exceed_cents


class VendorPolicy(_Model):
    preferences: dict[str, list[str]]
    """Trade -> vendor external references in preference order."""
    property_preferences: dict[str, dict[str, list[str]]] = Field(default_factory=dict)
    """Property external reference -> trade -> vendor refs; replaces the default list."""
    offer_timeout: Duration
    emergency_offer_timeout: Duration
    offer_timeout_in_business_hours: bool = True
    """Routine offer timeouts count only business hours; emergency timeouts are wall-clock."""

    def vendors_for(self, trade: str, property_ref: str | None) -> list[str]:
        if property_ref is not None:
            override = self.property_preferences.get(property_ref, {})
            if trade in override:
                return list(override[trade])
        return list(self.preferences.get(trade, []))


class SchedulingPolicy(_Model):
    windows_to_offer: int = Field(ge=1, le=5)
    window_length: Duration
    tenant_response_timeout: Duration
    tenant_reminder_after: Duration
    appointment_reminders: list[Duration] = Field(default_factory=list)
    """Offsets before the appointment window starts at which tenant and vendor are reminded."""


class VerificationPolicy(_Model):
    enabled: bool = True
    response_timeout: Duration
    on_timeout: Literal["close", "escalate"] = "close"


class ConversationPolicy(_Model):
    organization_name: str = Field(min_length=1)
    agent_name: str = Field(min_length=1)
    greeting: str = Field(min_length=1)
    continuity_window: Duration
    """An inbound message within this window of the last event continues the same thread."""
    follow_up_on_dropped_call: bool = True
    quiet_hours: TimeRange | None = None
    """Property-local hours during which non-urgent outbound messages are deferred."""


class PropertyOverride(_Model):
    ref: str
    timezone: TimeZoneName | None = None
    business_hours: BusinessHours | None = None


class PolicyMetadata(_Model):
    portfolio: str
    description: str = ""

    @field_validator("portfolio")
    @classmethod
    def _portfolio_format(cls, value: str) -> str:
        return _check_ident(value)


class Policy(_Model):
    api_version: Literal["relay.policy/v1"]
    metadata: PolicyMetadata
    business_hours: BusinessHours
    properties: list[PropertyOverride] = Field(default_factory=list)
    contacts: dict[str, Contact]
    safety: SafetyPolicy
    triage: TriagePolicy
    sla: SlaPolicy
    approval: ApprovalPolicy
    vendors: VendorPolicy
    scheduling: SchedulingPolicy
    verification: VerificationPolicy
    conversation: ConversationPolicy

    def property_override(self, property_ref: str | None) -> PropertyOverride | None:
        if property_ref is None:
            return None
        return next((p for p in self.properties if p.ref == property_ref), None)

    def timezone_for(self, property_ref: str | None) -> ZoneInfo:
        override = self.property_override(property_ref)
        if override is not None and override.timezone:
            return ZoneInfo(override.timezone)
        if override is not None and override.business_hours is not None:
            return ZoneInfo(override.business_hours.timezone)
        return ZoneInfo(self.business_hours.timezone)

    def business_hours_for(self, property_ref: str | None) -> BusinessHours:
        override = self.property_override(property_ref)
        if override is not None and override.business_hours is not None:
            return override.business_hours
        return self.business_hours

    def cross_reference_violations(self) -> list[PolicyViolation]:
        out: list[PolicyViolation] = []

        def contact_refs(path: str, chain: list[EscalationStep]) -> None:
            for i, step in enumerate(chain):
                if step.contact not in self.contacts:
                    out.append(
                        PolicyViolation(f"{path}[{i}].contact", f"unknown contact {step.contact!r}")
                    )

        for name in self.contacts:
            try:
                _check_ident(name)
            except ValueError as exc:
                out.append(PolicyViolation(f"contacts.{name}", str(exc)))

        seen_rules: set[str] = set()
        for i, rule in enumerate(self.safety.rules):
            if rule.id in seen_rules:
                out.append(
                    PolicyViolation(f"safety.rules[{i}].id", f"duplicate rule id {rule.id!r}")
                )
            seen_rules.add(rule.id)
            if rule.guidance is not None and rule.guidance not in self.safety.guidance:
                out.append(
                    PolicyViolation(
                        f"safety.rules[{i}].guidance",
                        f"rule {rule.id!r} names unknown guidance {rule.guidance!r}",
                    )
                )
            if rule.severity is Severity.EMERGENCY and rule.guidance is None:
                out.append(
                    PolicyViolation(
                        f"safety.rules[{i}].guidance",
                        f"emergency rule {rule.id!r} must name guidance to speak and send",
                    )
                )
        contact_refs("safety.on_call_chain", self.safety.on_call_chain)
        contact_refs("sla.escalation_chain", self.sla.escalation_chain)
        contact_refs("approval.notify_chain", self.approval.notify_chain)

        missing = [c.value for c in IssueCategory if c not in self.triage.categories]
        if missing:
            out.append(
                PolicyViolation("triage.categories", f"missing categories: {', '.join(missing)}")
            )
        trades = {c.trade for c in self.triage.categories.values()}
        for trade in sorted(trades - set(self.vendors.preferences)):
            out.append(
                PolicyViolation("vendors.preferences", f"no preference list for trade {trade!r}")
            )
        for prop, by_trade in self.vendors.property_preferences.items():
            for trade in by_trade:
                if trade not in trades:
                    out.append(
                        PolicyViolation(
                            f"vendors.property_preferences.{prop}.{trade}", "unknown trade"
                        )
                    )

        refs = [p.ref for p in self.properties]
        for ref in sorted({r for r in refs if refs.count(r) > 1}):
            out.append(PolicyViolation("properties", f"duplicate property ref {ref!r}"))

        for i, rem in enumerate(self.scheduling.appointment_reminders):
            if rem <= timedelta(0):
                out.append(
                    PolicyViolation(f"scheduling.appointment_reminders[{i}]", "must be positive")
                )
        return out
