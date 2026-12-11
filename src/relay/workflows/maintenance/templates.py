"""Outbound message texts for the maintenance lifecycle.

Plain and short: SMS segments cost money and people read these on a phone. Organization and
agent names come from ``policy.conversation``; emergency guidance comes verbatim from
``policy.safety.guidance``. Nothing here is customer-specific.

Privacy: a vendor receives the job summary, the property/unit label and severity with the
offer; the tenant's name, phone number and access notes are sent only after the vendor
has accepted and the tenant has chosen a time.

Pure functions only (they run inside workflow code).
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from zoneinfo import ZoneInfo

from relay.policy.model import ConversationPolicy
from relay.workflows.contracts import TimeWindow

_MAX_SUMMARY = 140


def summarize(description: str, limit: int = _MAX_SUMMARY) -> str:
    text = " ".join(description.split())
    if len(text) <= limit:
        return text
    cut = text[: limit - 1].rsplit(" ", 1)[0]
    return f"{cut}..."


def format_time(at: datetime, tz: ZoneInfo) -> str:
    local = at.astimezone(tz)
    hour = local.strftime("%I").lstrip("0")
    return f"{hour}:{local.strftime('%M %p')}"


def format_instant(at: datetime, tz: ZoneInfo) -> str:
    local = at.astimezone(tz)
    return f"{local.strftime('%a %b')} {local.day} {format_time(at, tz)}"


def format_window(window: TimeWindow, tz: ZoneInfo) -> str:
    start = window.start.astimezone(tz)
    day = f"{start.strftime('%a %b')} {start.day}"
    return f"{day} {format_time(window.start, tz)}-{format_time(window.end, tz)}"


def numbered_windows(windows: Sequence[TimeWindow], tz: ZoneInfo) -> str:
    return "; ".join(f"{i + 1}) {format_window(w, tz)}" for i, w in enumerate(windows))


def _sign(conv: ConversationPolicy) -> str:
    return f"- {conv.organization_name}"


# --- tenant ---------------------------------------------------------------------------------


def tenant_received(conv: ConversationPolicy, request_ref: str, severity: str) -> str:
    urgency = " We are treating it as urgent." if severity != "routine" else ""
    return (
        f"We received your maintenance request ({request_ref}).{urgency} "
        f"We will text you to schedule a visit. {_sign(conv)}"
    )


def tenant_merged(conv: ConversationPolicy) -> str:
    return (
        "There is already an open request for this issue at your unit. We added your report "
        f"to it and will keep you updated. {_sign(conv)}"
    )


def tenant_rejected(conv: ConversationPolicy) -> str:
    return (
        "Your maintenance request was reviewed and will not be scheduled at this time. "
        f"The property manager will follow up with details. {_sign(conv)}"
    )


def tenant_slot_prompt(
    conv: ConversationPolicy, unit_label: str, windows: Sequence[TimeWindow], tz: ZoneInfo
) -> str:
    return (
        f"A technician can come to {unit_label}: {numbered_windows(windows, tz)}. "
        f"Reply with the number that works for you. {_sign(conv)}"
    )


def tenant_slot_reminder(
    conv: ConversationPolicy, windows: Sequence[TimeWindow], tz: ZoneInfo
) -> str:
    return (
        f"Reminder: please pick a visit time: {numbered_windows(windows, tz)}. "
        f"Reply with the number. {_sign(conv)}"
    )


def tenant_confirmed(
    conv: ConversationPolicy, vendor_name: str, window: TimeWindow, tz: ZoneInfo
) -> str:
    return (
        f"Confirmed: {vendor_name} will visit {format_window(window, tz)}. "
        f"Reply here if you need to change it. {_sign(conv)}"
    )


def tenant_appointment_reminder(conv: ConversationPolicy, window: TimeWindow, tz: ZoneInfo) -> str:
    return f"Reminder: maintenance visit {format_window(window, tz)}. {_sign(conv)}"


def tenant_reschedule(conv: ConversationPolicy) -> str:
    return f"Your visit needs a new time. We will text you options shortly. {_sign(conv)}"


def tenant_verification(conv: ConversationPolicy) -> str:
    return (
        "The technician reported the repair as complete. Is the problem fixed? "
        f"Reply YES or NO. {_sign(conv)}"
    )


def tenant_not_resolved(conv: ConversationPolicy) -> str:
    return f"Thanks for letting us know. We are sending someone back. {_sign(conv)}"


def tenant_closed(conv: ConversationPolicy) -> str:
    return f"Your maintenance request is closed. Thank you. {_sign(conv)}"


def tenant_cancelled(conv: ConversationPolicy) -> str:
    return f"Your maintenance request has been cancelled. {_sign(conv)}"


# --- vendor ---------------------------------------------------------------------------------


def vendor_offer(
    conv: ConversationPolicy,
    *,
    summary: str,
    location: str,
    severity: str,
    code: str,
    windows: Sequence[TimeWindow],
    tz: ZoneInfo,
) -> str:
    sev = severity.upper() if severity != "routine" else "Routine"
    example = " ".join(str(i + 1) for i in range(0, len(windows), 2)) or "1"
    return (
        f"{conv.organization_name} job {code} ({sev}): {summary} at {location}. "
        f"Windows: {numbered_windows(windows, tz)}. "
        f"Reply YES {code} {example} for the windows you can do, or NO {code}."
    )


def vendor_offer_withdrawn(conv: ConversationPolicy, code: str) -> str:
    return f"Job {code} is no longer available. No action needed. {_sign(conv)}"


def vendor_booked(
    conv: ConversationPolicy,
    *,
    code: str,
    location: str,
    window: TimeWindow,
    tz: ZoneInfo,
    tenant_name: str,
    tenant_phone: str | None,
    access_notes: str | None,
) -> str:
    contact = f"{tenant_name} {tenant_phone}" if tenant_phone else tenant_name
    access = f" Access: {summarize(access_notes, 120)}." if access_notes else ""
    return (
        f"Job {code} booked {format_window(window, tz)} at {location}. "
        f"Tenant: {contact}.{access} Reply DONE {code} when complete. {_sign(conv)}"
    )


def vendor_appointment_reminder(
    conv: ConversationPolicy, code: str, window: TimeWindow, tz: ZoneInfo
) -> str:
    return f"Reminder: job {code} {format_window(window, tz)}. {_sign(conv)}"


def vendor_completion_check(conv: ConversationPolicy, code: str) -> str:
    return f"Is job {code} complete? Reply DONE {code} when finished. {_sign(conv)}"


def vendor_cancelled(conv: ConversationPolicy, code: str) -> str:
    return f"Job {code} has been cancelled. Please do not attend. {_sign(conv)}"


def vendor_rescheduled(conv: ConversationPolicy, code: str) -> str:
    return f"Job {code}: the visit time is being changed. We will confirm a new time. {_sign(conv)}"


# --- staff ----------------------------------------------------------------------------------


def page_emergency(summary: str, location: str, category: str, request_ref: str) -> str:
    return f"EMERGENCY {category} at {location}: {summary} (request {request_ref}). Acknowledge."


def emergency_follow_up(conv: ConversationPolicy, request_ref: str, summary: str) -> str:
    return (
        f"Acknowledged emergency, request {request_ref}: the resident wrote again: {summary}. "
        f"{_sign(conv)}"
    )


def approval_request(
    conv: ConversationPolicy, *, summary: str, location: str, amount_cents: int, request_ref: str
) -> str:
    return (
        f"Approval needed for request {request_ref} at {location}: {summary}. "
        f"Estimated ${amount_cents / 100:,.2f}. Review in the operator console. {_sign(conv)}"
    )


def approval_reminder(conv: ConversationPolicy, request_ref: str) -> str:
    return f"Reminder: request {request_ref} is still waiting for approval. {_sign(conv)}"


def operator_attention(conv: ConversationPolicy, request_ref: str, reason: str) -> str:
    return f"Request {request_ref} needs attention: {reason}. {_sign(conv)}"


def sla_escalation(
    conv: ConversationPolicy,
    request_ref: str,
    *,
    target: str,
    severity: str,
    due: datetime,
    stage: str,
    tz: ZoneInfo,
) -> str:
    what = "acknowledged" if target == "acknowledge" else "scheduled"
    return (
        f"SLA missed: request {request_ref} ({severity}) was due to be {what} by "
        f"{format_instant(due, tz)}. "
        f"Current stage: {stage.replace('_', ' ')}. {_sign(conv)}"
    )
