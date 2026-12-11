"""Tools the dialogue model can call, and their executor.

Trust model. Tool arguments are model output shaped by an untrusted caller, so every call is
validated with a pydantic model (``extra="forbid"``) and every reference to an existing
request is checked against the caller's own open requests before it reaches the workflow
gateway. Validation failures come back as ``ToolResult(is_error=True)`` worded so the model
can correct itself; they never include the rejected values.

Identity. Executors are shared across conversations, so the caller's identity is recomputed
per call from durable state: the conversation's origin address goes through the
``IdentityResolver``; a unit the caller stated earlier is remembered as an
``identity.resolved`` event (written by ``identify_unit``) and re-applied with the
resolver's own candidates, so the narrowing survives process restarts and channel switches.

Idempotency. ``ToolContext.idempotency_key`` is derived by the caller from the conversation
and the canonical arguments, so it is stable across retries of a turn -- and also equal for
an identical call made days later in the same long-lived conversation. It is therefore never
used on its own as the identity of a lasting effect; each tool binds it to the thing it acts
on:

* ``report_issue``: the request id is ``uuid5(key)`` while that request is open, so a retried
  or repeated identical report lands on the same workflow (``started=False``). When the
  request with that id is terminal (closed, cancelled, rejected, merged), the report is a
  new occurrence of the problem and the id advances deterministically to
  ``uuid5(derive_key("tool.report_issue.next", key, <terminal id>))``; a retry walks the
  same chain and lands on the same successor.
* ``add_issue_details``: the workflow message id is bound to the turn that produced it
  (``ToolContext.turn_id``, plus the call session for voice; see ``for_call``), so a retry of
  the turn deduplicates but the same words sent in a later message reach the workflow.
* ``choose_appointment_slot``: the selection id is bound to the slot prompt it answers, so
  choosing "option 1" again after a reschedule (a new prompt) is a new signal.
* ``request_human_callback``: at most one staff notification per conversation per
  ``callback_cooldown``; see ``_request_human_callback``.

Conversation events written by a tool use ids derived from the same bound identities, so
re-appending after a retry is a no-op.
"""

from __future__ import annotations

import logging
import re
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from relay.agent.prompts import stage_words
from relay.agent.readmodel import OpenPrompt, OpenPromptReader, OpenRequestReader
from relay.conversations.escalation import incident_rule, safety_request_ids
from relay.conversations.events import (
    HandoffRequested,
    IdentityResolved,
    MessageReceived,
    NewEvent,
    RequestLinked,
    SafetyDetected,
    StoredEvent,
)
from relay.conversations.protocols import (
    ConversationRecord,
    ConversationStore,
    IdentityResolution,
    IdentityResolver,
    Occupancy,
    PartyRecord,
    RequestSummary,
    ResolutionStatus,
)
from relay.conversations.staff import STAFF_NOTICE_NAMESPACE, describe_sender, notify_staff
from relay.dialogue.types import JsonValue, ToolCall, ToolContext, ToolEffect, ToolResult, ToolSpec
from relay.domain.clock import Clock, SystemClock
from relay.domain.enums import (
    ActorKind,
    Channel,
    ContactKind,
    IssueCategory,
    RequestStage,
)
from relay.domain.errors import Conflict, NotFound
from relay.domain.ids import derive_key
from relay.domain.refs import Actor
from relay.policy.model import Policy
from relay.policy.safety import SafetyAssessment, evaluate_safety
from relay.policy.store import PolicyVersion
from relay.storage.db import Database
from relay.workflows.contracts import (
    ContactRoute,
    IssueReport,
    MaintenanceRequestInput,
    ReportOutcome,
    RequestSnapshot,
    SafetyPrecheck,
    SlotSelection,
    TenantMessage,
    WorkflowGateway,
    workflow_id_for,
)

log = logging.getLogger(__name__)

type PolicyLoader = Callable[[uuid.UUID], Awaitable[PolicyVersion]]
"""Returns the portfolio's active policy version (number and document)."""

AGENT_ACTOR = Actor(kind=ActorKind.AGENT, id="dialogue-agent", display_name="Dialogue agent")
EVENT_TAIL = 200
"""How many recent conversation events are consulted for stated identity and delivered
safety guidance."""


MAX_REPORT_SUCCESSORS = 16
"""How many terminal requests one identical report may walk past before the tool stops and
asks for a human. Each step costs a workflow start attempt and a query; a conversation that
re-reported the same words this often needs staff attention, not another request."""
CALLBACK_KEY_NAMESPACE = STAFF_NOTICE_NAMESPACE
_UUID5 = uuid.NAMESPACE_URL


def request_id_for(idempotency_key: str) -> str:
    """The maintenance request id the first ``report_issue`` call with this key creates."""
    return str(uuid.uuid5(_UUID5, idempotency_key))


def successor_request_id(idempotency_key: str, terminal_request_id: str) -> str:
    """The request id an identical report uses once ``terminal_request_id`` has ended."""
    return str(
        uuid.uuid5(
            _UUID5, derive_key("tool.report_issue.next", idempotency_key, terminal_request_id)
        )
    )


def derived_event_id(idempotency_key: str, purpose: str) -> uuid.UUID:
    return uuid.uuid5(_UUID5, derive_key("agent.event", idempotency_key, purpose))


_URL = re.compile(r"(?i)\b(?:[a-z][a-z0-9+.-]*://|www\.)\S+|\b[\w.-]+\.[a-z]{2,}/\S*")
_EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
_PHONE = re.compile(r"\+?\d[\d\s().-]{5,}\d")
_PHONE_MIN_DIGITS = 7
"""Shorter digit runs (dates, times, unit numbers) stay: they carry no callback target."""
_SPACE = re.compile(r"\s+")
CALLBACK_NOTE_MAX_CHARS = 200


_DATE = re.compile(r"\d{4}-\d{1,2}-\d{1,2}|\d{1,2}[./-]\d{1,2}[./-](?:\d{4}|\d{2})")


def _strip_phone(match: re.Match[str]) -> str:
    text = match.group(0)
    if _DATE.fullmatch(text.strip()):
        return text
    digits = sum(ch.isdigit() for ch in text)
    return "[number removed]" if digits >= _PHONE_MIN_DIGITS else text


def sanitize_callback_note(reason: str) -> str:
    """The model-supplied callback reason as it may appear in a staff notification.

    The text originates with whoever wrote to or called the number, so it is treated as
    untrusted: links, e-mail addresses and phone numbers are removed (staff call back the
    conversation's own origin address, which the notification states separately), control
    characters and runs of whitespace collapse to single spaces, and the length is capped.
    This keeps the notification from carrying a caller-chosen link or number under the
    organisation's sender identity.
    """
    text = _URL.sub("[link removed]", reason)
    text = _EMAIL.sub("[address removed]", text)
    text = _PHONE.sub(_strip_phone, text)
    text = "".join(ch if ch.isprintable() else " " for ch in text)
    text = _SPACE.sub(" ", text).strip()
    if len(text) > CALLBACK_NOTE_MAX_CHARS:
        text = text[: CALLBACK_NOTE_MAX_CHARS - 1].rstrip() + "…"
    return text or "(no reason given)"


# --- argument models -----------------------------------------------------------------------------


class _Args(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True, frozen=True)


class NoArgs(_Args):
    pass


class RequestRef(_Args):
    request_id: uuid.UUID = Field(description="Id of one of the resident's open requests.")


class IdentifyUnitArgs(_Args):
    stated: str = Field(
        min_length=1,
        max_length=200,
        description="What the resident said identifies their home: street address, unit "
        "number and/or name, in their words.",
    )


class ReportIssueArgs(_Args):
    description: str = Field(
        min_length=3,
        max_length=2000,
        description="The problem in one or two plain sentences, as confirmed with the resident.",
    )
    confirmed_with_caller: bool = Field(
        description="True only after the resident confirmed the unit and the restated issue."
    )
    category_hint: IssueCategory | None = Field(
        default=None, description="Best-fitting category, if clear."
    )
    location_detail: str | None = Field(
        default=None, max_length=300, description="Where in the home, e.g. kitchen sink."
    )
    permission_to_enter: bool | None = Field(
        default=None, description="Whether maintenance may enter if no one is home."
    )
    access_notes: str | None = Field(
        default=None, max_length=300, description="Pets, alarm, gate code instructions."
    )
    availability_notes: str | None = Field(
        default=None, max_length=300, description="When the resident is usually available."
    )


class AddIssueDetailsArgs(_Args):
    request_id: uuid.UUID = Field(description="Id of one of the resident's open requests.")
    details: str = Field(min_length=1, max_length=2000, description="The new information.")


class ChooseSlotArgs(_Args):
    option_number: int = Field(
        ge=1, le=10, description="The option number as listed (1 is the first option)."
    )
    request_id: uuid.UUID | None = Field(
        default=None,
        description="Required only when more than one request has open appointment options.",
    )


class CallbackArgs(_Args):
    reason: str = Field(
        min_length=1, max_length=300, description="Why a staff member should call back."
    )
    urgent: bool = Field(
        default=False, description="True if the resident cannot wait until business hours."
    )


def _inline_refs(node: Any, defs: Mapping[str, Any]) -> Any:
    if isinstance(node, dict):
        ref = node.get("$ref")
        if isinstance(ref, str) and ref.startswith("#/$defs/"):
            return _inline_refs(defs[ref.removeprefix("#/$defs/")], defs)
        return {k: _inline_refs(v, defs) for k, v in node.items() if k not in ("title", "$defs")}
    if isinstance(node, list):
        return [_inline_refs(v, defs) for v in node]
    return node


def json_schema_for(model: type[BaseModel]) -> dict[str, JsonValue]:
    """Self-contained JSON schema (no ``$ref``) for a tool's argument model."""
    schema = model.model_json_schema()
    inlined: dict[str, JsonValue] = _inline_refs(schema, schema.get("$defs", {}))
    inlined.setdefault("properties", {})
    inlined["additionalProperties"] = False
    return inlined


# --- tool table ----------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _Tool:
    spec: ToolSpec
    args: type[_Args]


def _tool(
    name: str, description: str, args: type[_Args], effect: ToolEffect, timeout_s: float
) -> _Tool:
    spec = ToolSpec(name, description, json_schema_for(args), effect, timeout_s)
    return _Tool(spec, args)


TOOLS: tuple[_Tool, ...] = (
    _tool(
        "lookup_open_requests",
        "List the resident's open maintenance requests with their current status.",
        NoArgs,
        ToolEffect.READ_ONLY,
        5.0,
    ),
    _tool(
        "get_request_status",
        "Get the detailed status of one of the resident's open maintenance requests.",
        RequestRef,
        ToolEffect.READ_ONLY,
        5.0,
    ),
    _tool(
        "identify_unit",
        "Match the resident to their home using what they said (address, unit, name). Use when "
        "the unit is not confirmed.",
        IdentifyUnitArgs,
        ToolEffect.SIDE_EFFECTING,
        8.0,
    ),
    _tool(
        "report_issue",
        "Create a maintenance request for the resident's confirmed unit. Only after the "
        "resident confirmed the unit and the restated issue.",
        ReportIssueArgs,
        ToolEffect.SIDE_EFFECTING,
        15.0,
    ),
    _tool(
        "add_issue_details",
        "Add new information from the resident to one of their open maintenance requests.",
        AddIssueDetailsArgs,
        ToolEffect.SIDE_EFFECTING,
        8.0,
    ),
    _tool(
        "choose_appointment_slot",
        "Record the resident's choice among the appointment options offered for a request.",
        ChooseSlotArgs,
        ToolEffect.SIDE_EFFECTING,
        8.0,
    ),
    _tool(
        "request_human_callback",
        "Ask a staff member to contact the resident. Use when you cannot help further.",
        CallbackArgs,
        ToolEffect.SIDE_EFFECTING,
        8.0,
    ),
)


# --- dependencies and caller state ---------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ToolDependencies:
    database: Database
    gateway: WorkflowGateway
    identity: IdentityResolver
    conversations: ConversationStore
    policy: PolicyLoader
    requests: OpenRequestReader
    prompts: OpenPromptReader
    clock: Clock = field(default_factory=SystemClock)
    callback_cooldown: timedelta = timedelta(hours=4)
    """Minimum spacing of staff callback notifications from one conversation. Within it a
    further ``request_human_callback`` reports the earlier notification instead of sending
    another, which bounds what any single sender can make the system text or page to staff."""

    def __post_init__(self) -> None:
        if self.callback_cooldown <= timedelta(0):
            raise ValueError("callback_cooldown must be positive")


@dataclass(frozen=True, slots=True)
class _Caller:
    portfolio_id: uuid.UUID
    conversation: ConversationRecord
    resolution: IdentityResolution
    party: PartyRecord | None
    occupancy: Occupancy | None
    tail: tuple[StoredEvent, ...]

    @property
    def identified(self) -> bool:
        return self.party is not None and self.occupancy is not None


def _contact_kind(address: str) -> ContactKind:
    return ContactKind.EMAIL if "@" in address else ContactKind.PHONE


def _candidates(resolution: IdentityResolution) -> list[PartyRecord]:
    seen: dict[uuid.UUID, PartyRecord] = {}
    for p in (resolution.party, *resolution.candidates):
        if p is not None and p.id not in seen:
            seen[p.id] = p
    return list(seen.values())


def _stated_identity(tail: Sequence[StoredEvent]) -> IdentityResolved | None:
    for event in reversed(tail):
        payload = event.payload
        if (
            isinstance(payload, IdentityResolved)
            and payload.status == "resolved"
            and payload.party_id is not None
            and payload.unit_ref is not None
        ):
            return payload
    return None


def _pick_identity(
    resolution: IdentityResolution,
    attached_party: uuid.UUID | None,
    stated: IdentityResolved | None,
) -> tuple[PartyRecord | None, Occupancy | None]:
    candidates = _candidates(resolution)
    if stated is not None:
        for party in candidates:
            if party.id != stated.party_id:
                continue
            for occ in party.active_occupancies:
                if occ.unit_ref == stated.unit_ref:
                    return party, occ
    if (
        resolution.status is ResolutionStatus.RESOLVED
        and resolution.party is not None
        and resolution.occupancy is not None
    ):
        return resolution.party, resolution.occupancy
    if attached_party is not None:
        for party in candidates:
            if party.id == attached_party:
                active = party.active_occupancies
                return party, active[0] if len(active) == 1 else None
    return None, None


def _summary_line(r: RequestSummary) -> str:
    line = (
        f"- id {r.request_id}: {r.title} (category {r.category}, severity {r.severity.value}, "
        f"status: {stage_words(r.stage.value)}"
    )
    if r.scheduled_start is not None:
        line += f", scheduled start {r.scheduled_start.isoformat()}"
    return line + ")"


def _is_terminal(stage: str) -> bool:
    try:
        return RequestStage(stage).is_terminal
    except ValueError:  # a stage this build does not know is not assumed to be over
        return False


def _short_ref(request_id: str) -> str:
    return request_id.replace("-", "")[:8].upper()


def _ok(call: ToolCall, content: str, data: Mapping[str, JsonValue] | None = None) -> ToolResult:
    return ToolResult(call.call_id, content, is_error=False, data=dict(data) if data else None)


def _refuse(call: ToolCall, content: str, reason: str) -> ToolResult:
    return ToolResult(call.call_id, content, is_error=True, data={"reason": reason})


def _validation_message(name: str, exc: ValidationError) -> str:
    problems = []
    for err in exc.errors(include_input=False, include_url=False):
        loc = ".".join(str(p) for p in err["loc"]) or "arguments"
        problems.append(f"{loc}: {err['msg']}")
    return (
        f"Invalid arguments for {name}: " + "; ".join(problems[:6]) + ". Fix them and call again."
    )


# --- the executor --------------------------------------------------------------------------------


class AgentToolExecutor:
    """``relay.dialogue.protocols.ToolExecutor`` for the maintenance agent.

    One instance serves every text conversation. Voice calls should use ``for_call``: the
    voice engine numbers turns per call (``<conversation>:<n>``), so without the call
    session id two calls in one conversation would produce the same turn identity."""

    def __init__(self, deps: ToolDependencies, *, call_session_id: uuid.UUID | None = None) -> None:
        self._deps = deps
        self._call_session_id = call_session_id
        self._tools = {t.spec.name: t for t in TOOLS}
        self._handlers: dict[str, Callable[[Any, ToolCall, ToolContext], Awaitable[ToolResult]]] = {
            "lookup_open_requests": self._lookup_open_requests,
            "get_request_status": self._get_request_status,
            "identify_unit": self._identify_unit,
            "report_issue": self._report_issue,
            "add_issue_details": self._add_issue_details,
            "choose_appointment_slot": self._choose_appointment_slot,
            "request_human_callback": self._request_human_callback,
        }

    def for_call(self, call_session_id: uuid.UUID) -> AgentToolExecutor:
        """An executor for one voice call; tool effects are attributed to that call's turns."""
        return AgentToolExecutor(self._deps, call_session_id=call_session_id)

    def specs(self, channel: Channel) -> tuple[ToolSpec, ...]:
        if channel is Channel.SYSTEM:
            return ()
        return tuple(t.spec for t in TOOLS)

    def spec(self, name: str) -> ToolSpec | None:
        tool = self._tools.get(name)
        return tool.spec if tool else None

    async def execute(self, call: ToolCall, ctx: ToolContext) -> ToolResult:
        tool = self._tools.get(call.name)
        if tool is None:
            return _refuse(
                call, f"Unknown tool {call.name!r}. Use only the tools provided.", "unknown_tool"
            )
        try:
            args = tool.args.model_validate(dict(call.arguments))
        except ValidationError as exc:
            return _refuse(call, _validation_message(call.name, exc), "invalid_arguments")
        log.info(
            "agent tool call",
            extra={
                "tool": call.name,
                "conversation_id": ctx.conversation_id,
                "turn_id": ctx.turn_id,
            },
        )
        return await self._handlers[call.name](args, call, ctx)

    # --- shared helpers --------------------------------------------------------------------------

    async def _caller(self, ctx: ToolContext) -> _Caller:
        deps = self._deps
        portfolio_id = uuid.UUID(ctx.portfolio_id)
        conversation_id = uuid.UUID(ctx.conversation_id)
        record = await deps.conversations.get(conversation_id)
        tail = await deps.conversations.read(
            conversation_id, after_seq=max(0, record.last_seq - EVENT_TAIL), limit=EVENT_TAIL
        )
        if record.party_id is None and _unverified_sender(tail, record.origin_address):
            # The thread's address arrived on an e-mail that was not authenticated: it says
            # nothing about who wrote it, so it does not identify a resident here either.
            resolution = IdentityResolution(
                status=ResolutionStatus.UNKNOWN,
                party=None,
                candidates=(),
                occupancy=None,
                method="sender_unverified",
            )
        else:
            resolution = await deps.identity.resolve(
                portfolio_id=portfolio_id,
                kind=_contact_kind(record.origin_address),
                address=record.origin_address,
            )
        attached = record.party_id or (uuid.UUID(ctx.party_id) if ctx.party_id else None)
        party, occupancy = _pick_identity(resolution, attached, _stated_identity(tail))
        return _Caller(portfolio_id, record, resolution, party, occupancy, tuple(tail))

    async def _owned_requests(self, caller: _Caller) -> Sequence[RequestSummary]:
        party_id = caller.party.id if caller.party is not None else None
        unit_ref = caller.occupancy.unit_ref if caller.occupancy is not None else None
        if party_id is None and unit_ref is None:
            return ()
        return await self._deps.requests.open_requests(
            portfolio_id=caller.portfolio_id, party_id=party_id, unit_ref=unit_ref
        )

    async def _owned_request(self, caller: _Caller, request_id: uuid.UUID) -> RequestSummary | None:
        return next(
            (r for r in await self._owned_requests(caller) if r.request_id == request_id), None
        )

    def _turn_key(self, ctx: ToolContext, namespace: str) -> str:
        """``ctx.idempotency_key`` bound to the turn that issued the call: stable when that turn
        is retried (text turn ids derive from the inbound event id), distinct for a later turn
        that happens to repeat the same arguments."""
        scope = str(self._call_session_id) if self._call_session_id is not None else "-"
        return derive_key(namespace, ctx.idempotency_key, scope, ctx.turn_id)

    def _event(
        self, ctx: ToolContext, purpose: str, payload: Any, *, key: str | None = None
    ) -> NewEvent:
        return NewEvent(
            event_id=derived_event_id(key or ctx.idempotency_key, purpose),
            channel=ctx.channel,
            actor=AGENT_ACTOR,
            occurred_at=self._deps.clock.now(),
            payload=payload,
        )

    _UNIDENTIFIED = (
        "The resident's home is not confirmed yet. Ask for their street address and unit "
        "number, then call identify_unit."
    )

    # --- read-only tools -------------------------------------------------------------------------

    async def _lookup_open_requests(
        self, _: NoArgs, call: ToolCall, ctx: ToolContext
    ) -> ToolResult:
        caller = await self._caller(ctx)
        if caller.party is None and caller.occupancy is None:
            return _refuse(call, self._UNIDENTIFIED, "identity_unresolved")
        requests = await self._owned_requests(caller)
        if not requests:
            return _ok(call, "The resident has no open maintenance requests.", {"requests": []})
        content = "Open maintenance requests:\n" + "\n".join(_summary_line(r) for r in requests)
        return _ok(call, content, {"requests": [str(r.request_id) for r in requests]})

    async def _get_request_status(
        self, args: RequestRef, call: ToolCall, ctx: ToolContext
    ) -> ToolResult:
        caller = await self._caller(ctx)
        if await self._owned_request(caller, args.request_id) is None:
            return _refuse(
                call,
                "That id is not one of this resident's open requests. Use lookup_open_requests "
                "to get the right id.",
                "not_owned",
            )
        try:
            snap = await self._deps.gateway.snapshot(str(args.request_id))
        except NotFound:
            return _refuse(call, "That request could not be found.", "not_found")
        parts = [
            f"Request {_short_ref(snap.request_id)}: {snap.title}.",
            f"Status: {stage_words(snap.stage)}. Severity: {snap.severity}. "
            f"Category: {snap.category}.",
        ]
        if snap.schedule is not None:
            parts.append(
                f"Appointment window: {snap.schedule.start.isoformat()} to "
                f"{snap.schedule.end.isoformat()}."
            )
        waiting = sorted({p.kind.replace("_", " ") for p in snap.pending})
        if waiting:
            parts.append("Waiting on: " + ", ".join(waiting) + ".")
        if snap.duplicate_of:
            parts.append("It was merged into an existing request for the same problem.")
        return _ok(
            call,
            " ".join(parts),
            {"request_id": snap.request_id, "stage": snap.stage, "severity": snap.severity},
        )

    # --- side-effecting tools --------------------------------------------------------------------

    async def _identify_unit(
        self, args: IdentifyUnitArgs, call: ToolCall, ctx: ToolContext
    ) -> ToolResult:
        caller = await self._caller(ctx)
        if caller.party is not None and caller.occupancy is not None:
            return _ok(
                call,
                self._identified_text(caller.party, caller.occupancy),
                self._identity_data(caller.party, caller.occupancy),
            )
        narrowed = await self._deps.identity.narrow(caller.resolution, stated=args.stated)
        party, occupancy = _pick_identity(narrowed, None, None)
        if party is None or occupancy is None:
            return _ok(
                call,
                "No unique match for what the resident said. Ask once more for the exact street "
                "address and unit number. If it still does not match, use "
                "request_human_callback instead of reporting an issue.",
                {"status": narrowed.status.value},
            )
        conversation_id = caller.conversation.id
        await self._deps.conversations.attach_party(conversation_id, party.id)
        await self._deps.conversations.append(
            conversation_id,
            [
                self._event(
                    ctx,
                    "identity",
                    IdentityResolved(
                        status="resolved",
                        party_id=party.id,
                        method="stated_unit",
                        unit_ref=occupancy.unit_ref,
                        property_ref=occupancy.property_ref,
                    ),
                )
            ],
        )
        return _ok(
            call, self._identified_text(party, occupancy), self._identity_data(party, occupancy)
        )

    @staticmethod
    def _identified_text(party: PartyRecord, occupancy: Occupancy) -> str:
        return (
            f"Matched resident {party.display_name}, unit {occupancy.unit_label} at "
            f"{occupancy.property_label}. Confirm the unit with the resident before reporting."
        )

    @staticmethod
    def _identity_data(party: PartyRecord, occupancy: Occupancy) -> dict[str, JsonValue]:
        return {"status": "resolved", "party_id": str(party.id), "unit_ref": occupancy.unit_ref}

    async def _report_issue(
        self, args: ReportIssueArgs, call: ToolCall, ctx: ToolContext
    ) -> ToolResult:
        if not args.confirmed_with_caller:
            return _refuse(
                call,
                "Not reported. First confirm the unit and restate the issue to the resident; "
                "call again with confirmed_with_caller true once they agree.",
                "not_confirmed",
            )
        caller = await self._caller(ctx)
        if caller.party is None or caller.occupancy is None:
            return _refuse(
                call,
                "Not reported: " + self._UNIDENTIFIED + " If they cannot be identified, use "
                "request_human_callback.",
                "identity_unresolved",
            )
        active = await self._deps.policy(caller.portfolio_id)
        now = self._deps.clock.now()
        precheck, emergency_rule = self._precheck(args, active.policy, caller, ctx.channel, now)
        party, occ = caller.party, caller.occupancy

        def request_input(request_id: str) -> MaintenanceRequestInput:
            return MaintenanceRequestInput(
                request_id=request_id,
                portfolio_id=str(caller.portfolio_id),
                policy_version=active.version,
                tenant_name=party.display_name,
                contact=_contact_route(party, ctx.channel),
                unit_ref=occ.unit_ref,
                property_ref=occ.property_ref,
                unit_label=occ.unit_label,
                property_label=occ.property_label,
                issue=IssueReport(
                    description=args.description,
                    reported_via=ctx.channel.value,
                    reported_at=now,
                    category_hint=args.category_hint.value if args.category_hint else None,
                    location_detail=args.location_detail,
                    permission_to_enter=args.permission_to_enter,
                    access_notes=args.access_notes,
                    availability_notes=args.availability_notes,
                ),
                conversation_id=str(caller.conversation.id),
                tenant_party_id=str(party.id),
                tenant_ref=party.external_ref,
                safety_precheck=precheck,
            )

        existing: RequestSnapshot | None = None
        if emergency_rule is not None:
            incident = await self._report_emergency(
                args, ctx, caller.conversation.id, emergency_rule, request_input
            )
            if incident is not None:
                outcome, existing = incident
                return await self._reported(call, ctx, caller, precheck, outcome, existing)

        # The workflow id policy (REJECT_DUPLICATE) also rejects ids of closed workflows, so
        # "not started" alone does not mean the problem is being handled. Walk the
        # deterministic successor chain past terminal requests until one is started or open.
        request_id = request_id_for(ctx.idempotency_key)
        for _ in range(MAX_REPORT_SUCCESSORS):
            outcome = await self._deps.gateway.report_issue(request_input(request_id))
            if outcome.started:
                existing = None
                break
            existing = await self._snapshot_or_none(outcome.request_id)
            if existing is None or not _is_terminal(existing.stage):
                break
            request_id = successor_request_id(ctx.idempotency_key, outcome.request_id)
        else:
            log.warning(
                "report_issue successor chain exhausted",
                extra={"conversation_id": ctx.conversation_id, "turn_id": ctx.turn_id},
            )
            return _refuse(
                call,
                "Not reported: this resident has reported the same words many times before and "
                "every earlier request is closed. Use request_human_callback so a staff member "
                "can look at it.",
                "report_limit",
            )
        return await self._reported(call, ctx, caller, precheck, outcome, existing)

    async def _report_emergency(
        self,
        args: ReportIssueArgs,
        ctx: ToolContext,
        conversation_id: uuid.UUID,
        rule_id: str,
        request_input: Callable[[str], MaintenanceRequestInput],
    ) -> tuple[ReportOutcome, RequestSnapshot | None] | None:
        """Report an emergency on the safety escalator's incident ids.

        The deterministic safety path (``relay.conversations.escalation``) starts a request
        for every emergency it detects, under ``safety_request_id(conversation, rule, n)``,
        while the dialogue keeps collecting details -- so the model's ``report_issue`` for the
        same gas leak usually follows it. Using the same ids makes the two converge whatever
        their order: whichever starts first owns the incident (REJECT_DUPLICATE turns the
        other start into a no-op), and the later one adds its description to that request
        instead of opening a second emergency that would page the whole on-call chain again
        and need its own acknowledgement. Candidates whose request has ended are skipped (a
        new incident); a merged request is followed to the request it was merged into.

        ``None`` when every candidate is used up; the caller then falls back to the
        tool's own ids."""
        gateway = self._deps.gateway
        for rid in safety_request_ids(conversation_id, rule_id):
            outcome = await gateway.report_issue(request_input(str(rid)))
            if outcome.started:
                return outcome, None
            snap = await self._snapshot_or_none(outcome.request_id)
            target = outcome
            if snap is not None and snap.stage == RequestStage.MERGED and snap.duplicate_of:
                merged_into = await self._snapshot_or_none(snap.duplicate_of)
                if merged_into is not None and not _is_terminal(merged_into.stage):
                    snap = merged_into
                    target = ReportOutcome(
                        snap.request_id, workflow_id_for(snap.request_id), started=False
                    )
            if snap is not None and _is_terminal(snap.stage):
                continue
            message = TenantMessage(
                message_id=str(uuid.uuid5(_UUID5, self._turn_key(ctx, "agent.report.follow_up"))),
                text=_follow_up_text(args),
                channel=ctx.channel.value,
                received_at=self._deps.clock.now(),
            )
            try:
                await gateway.tenant_message(target.request_id, message)
            except NotFound:
                continue  # ended between the query and the signal
            return target, snap
        return None

    async def _reported(
        self,
        call: ToolCall,
        ctx: ToolContext,
        caller: _Caller,
        precheck: SafetyPrecheck,
        outcome: ReportOutcome,
        existing: RequestSnapshot | None,
    ) -> ToolResult:
        await self._deps.conversations.append(
            caller.conversation.id,
            [
                self._event(
                    ctx,
                    f"request_linked.{outcome.request_id}",
                    RequestLinked(
                        request_id=uuid.UUID(outcome.request_id),
                        workflow_id=outcome.workflow_id,
                        relation="created" if outcome.started else "follow_up",
                    ),
                )
            ],
        )
        ref = _short_ref(outcome.request_id)
        data: dict[str, JsonValue] = {
            "request_id": outcome.request_id,
            "workflow_id": outcome.workflow_id,
            "started": outcome.started,
            "precheck_severity": precheck.severity,
        }
        if outcome.started:
            content = f"Maintenance request recorded, reference {ref}."
            if precheck.severity == "emergency":
                content += (
                    " It is flagged as an emergency and escalated to the on-call team "
                    "automatically."
                )
        else:
            content = f"This issue is already recorded as open request {ref}"
            if existing is not None:
                content += f" (status: {stage_words(existing.stage)})"
                data["stage"] = existing.stage
                if existing.severity == "emergency":
                    content += "; it is being handled as an emergency"
            content += ". Nothing new was created."
        content += " Next steps (review, contractor, appointment options) are handled by the team."
        return _ok(call, content, data)

    async def _snapshot_or_none(self, request_id: str) -> RequestSnapshot | None:
        """Current state of a request whose id already exists. ``None`` if the workflow
        cannot be found by query although its id is taken (it is then treated as open:
        claiming it closed could duplicate a live request)."""
        try:
            return await self._deps.gateway.snapshot(request_id)
        except NotFound:
            return None

    @staticmethod
    def _precheck(
        args: ReportIssueArgs, policy: Policy, caller: _Caller, channel: Channel, now: datetime
    ) -> tuple[SafetyPrecheck, str | None]:
        """Deterministic safety evaluation of the reported text. Always attached: a report
        no rule matches carries ``routine``/hint category, the floor the workflow can only
        raise. Also returns the rule that names the incident when the text is an emergency
        (the top rule, as the safety escalator picks it)."""
        assert caller.occupancy is not None
        text = " ".join(x for x in (args.description, args.location_detail) if x)
        local_date = now.astimezone(policy.timezone_for(caller.occupancy.property_ref)).date()
        assessment: SafetyAssessment = evaluate_safety(text, policy.safety, local_date=local_date)
        if assessment.severity is None or assessment.category is None:
            category = args.category_hint or IssueCategory.OTHER
            return SafetyPrecheck(severity="routine", category=category.value), None
        delivered = any(
            isinstance(e.payload, SafetyDetected)
            and e.payload.guidance_delivered
            and e.payload.guidance_key == assessment.guidance_key
            for e in caller.tail
        )
        precheck = SafetyPrecheck(
            severity=assessment.severity.value,
            category=assessment.category.value,
            rule_ids=[m.rule_id for m in assessment.matches],
            guidance_key=assessment.guidance_key,
            guidance_delivered_via=[channel.value] if delivered else [],
        )
        if not assessment.is_emergency:
            return precheck, None
        return precheck, incident_rule(assessment)

    async def _add_issue_details(
        self, args: AddIssueDetailsArgs, call: ToolCall, ctx: ToolContext
    ) -> ToolResult:
        caller = await self._caller(ctx)
        if await self._owned_request(caller, args.request_id) is None:
            return _refuse(
                call,
                "That id is not one of this resident's open requests. Use lookup_open_requests.",
                "not_owned",
            )
        # The workflow deduplicates message ids for the request's lifetime: the id must repeat
        # for a retry of this turn and must not repeat for the same words in a later message.
        message = TenantMessage(
            message_id=str(uuid.uuid5(_UUID5, self._turn_key(ctx, "agent.details"))),
            text=args.details,
            channel=ctx.channel.value,
            received_at=self._deps.clock.now(),
        )
        try:
            await self._deps.gateway.tenant_message(str(args.request_id), message)
        except NotFound:
            return _refuse(call, "That request is no longer open.", "not_found")
        return _ok(
            call, "The details were added to the request.", {"request_id": str(args.request_id)}
        )

    async def _choose_appointment_slot(
        self, args: ChooseSlotArgs, call: ToolCall, ctx: ToolContext
    ) -> ToolResult:
        caller = await self._caller(ctx)
        if caller.party is None:
            return _refuse(call, self._UNIDENTIFIED, "identity_unresolved")
        prompts = [
            p
            for p in await self._deps.prompts.open_prompts(
                portfolio_id=caller.portfolio_id, party_id=caller.party.id
            )
            if p.kind == "slot_selection"
        ]
        if args.request_id is not None:
            prompts = [p for p in prompts if p.request_id == args.request_id]
        if not prompts:
            return _refuse(
                call, "There is no open appointment choice for the resident.", "no_open_prompt"
            )
        if len({p.request_id for p in prompts}) > 1:
            ids = ", ".join(sorted({str(p.request_id) for p in prompts}))
            return _refuse(
                call,
                f"Several requests have open appointment options ({ids}). Ask which one and pass "
                "request_id.",
                "ambiguous_prompt",
            )
        prompt: OpenPrompt = prompts[0]  # newest offer for that request
        if args.option_number > len(prompt.options):
            return _refuse(
                call,
                f"Option {args.option_number} does not exist; there are {len(prompt.options)} "
                "options.",
                "invalid_option",
            )
        # Bound to the prompt answered: after a reschedule the workflow issues a new prompt,
        # and the same option number for it is a new choice, not a repeat of the old one.
        selection = SlotSelection(
            selection_id=str(
                uuid.uuid5(_UUID5, derive_key("agent.slot", ctx.idempotency_key, prompt.prompt_id))
            ),
            prompt_id=str(prompt.prompt_id),
            option_index=args.option_number - 1,
            received_at=self._deps.clock.now(),
        )
        try:
            await self._deps.gateway.slot_selected(str(prompt.request_id), selection)
        except (NotFound, Conflict):
            return _refuse(call, "That appointment offer is no longer open.", "prompt_closed")
        label = prompt.options[args.option_number - 1]
        return _ok(
            call,
            f"Choice recorded: option {args.option_number} ({label}). Confirmation follows "
            "once the appointment is booked.",
            {"request_id": str(prompt.request_id), "option_index": args.option_number - 1},
        )

    async def _request_human_callback(
        self, args: CallbackArgs, call: ToolCall, ctx: ToolContext
    ) -> ToolResult:
        """Notify the first SLA-escalation contact, at most once per conversation per
        ``callback_cooldown`` (``relay.conversations.staff.notify_staff``).

        Anyone who can text or call the number reaches this tool, and the model words the
        reason, so neither the count nor the content of staff notifications may be left to
        the conversation: the count is bounded by the notice chain (a retry of the turn that
        sent the notice finds it and reports it rather than sending again), the reason is
        sanitised (``sanitize_callback_note``), and unidentified senders are labelled as
        unverified.
        """
        caller = await self._caller(ctx)
        active = await self._deps.policy(caller.portfolio_id)
        conversation_id = caller.conversation.id
        async with self._deps.database.transaction() as conn:
            notice = await notify_staff(
                conn,
                policy=active.policy,
                portfolio_id=caller.portfolio_id,
                conversation_id=conversation_id,
                summary=_callback_summary(args, caller, ctx),
                subject=f"{active.policy.conversation.organization_name}: resident callback "
                "requested",
                urgent=args.urgent,
                cooldown=self._deps.callback_cooldown,
            )
        await self._deps.conversations.append(
            conversation_id,
            [
                self._event(
                    ctx,
                    "handoff",
                    HandoffRequested(reason="callback_requested"),
                    key=notice.idempotency_key,
                )
            ],
        )
        data: dict[str, JsonValue] = {
            "outbox_id": str(notice.outbox_id),
            "created": notice.created,
            "requested_at": notice.requested_at.isoformat(),
        }
        if notice.created:
            return _ok(call, "A staff member has been asked to contact the resident.", data)
        hours = self._deps.callback_cooldown.total_seconds() / 3600
        return _ok(
            call,
            "A staff member was already asked to contact the resident within the last "
            f"{hours:g} hours; no further request was sent. Tell the resident the earlier "
            "request stands and a team member will be in touch.",
            data,
        )


def _unverified_sender(tail: Sequence[StoredEvent], origin_address: str) -> bool:
    return any(
        isinstance(e.payload, MessageReceived)
        and not e.payload.sender_verified
        and e.payload.from_address.strip().lower() == origin_address.strip().lower()
        for e in tail
    )


def _follow_up_text(args: ReportIssueArgs) -> str:
    parts = [args.description]
    for label, value in (
        ("Location", args.location_detail),
        ("Access", args.access_notes),
        ("Availability", args.availability_notes),
    ):
        if value:
            parts.append(f"{label}: {value}")
    if args.permission_to_enter is not None:
        parts.append(f"Permission to enter: {'yes' if args.permission_to_enter else 'no'}")
    return "\n".join(parts)


def _contact_route(party: PartyRecord, channel: Channel) -> ContactRoute:
    phone = party.phones[0] if party.phones else None
    email = party.emails[0] if party.emails else None
    preferred = "email" if (channel is Channel.EMAIL and email) or not phone else "sms"
    return ContactRoute(phone=phone, email=email, preferred=preferred)


def _callback_summary(args: CallbackArgs, caller: _Caller, ctx: ToolContext) -> str:
    occ = caller.occupancy
    who = describe_sender(
        caller.party.display_name if caller.party is not None else None,
        occ.unit_label if occ is not None else None,
        occ.property_label if occ is not None else None,
    )
    return (
        f"Callback requested{' (urgent)' if args.urgent else ''} by {who} at "
        f"{caller.conversation.origin_address} via {ctx.channel.value}. "
        f"Stated reason: {sanitize_callback_note(args.reason)} "
        f"Conversation {caller.conversation.id}."
    )
