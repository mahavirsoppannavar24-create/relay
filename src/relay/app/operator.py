"""Operator API (``/v1``): read projections, issue commands, manage policy.

Reads come from the projections the workflow activities write (one writer per fact);
the only live read is the request detail, which asks the workflow for its snapshot and falls
back to the projection when the workflow is closed or unreachable. Every mutation goes
through ``_idempotent``:

1. ``Idempotency-Key`` is required. The workflow ``command_id`` is derived from it together
   with the action and target, so a key reused on another request cannot collide with an
   unrelated decision (``decisions.command_id`` is globally unique).
2. ``idempotency.begin`` records the attempt (scope ``operator``) with a hash of
   ``(action, target, actor, body)``: a replay returns the stored response verbatim
   (``Idempotent-Replayed: true``), a different payload under the same key is a 409, and a
   concurrent duplicate is a 409 asking to retry.
3. The command runs (a Temporal Update whose update id is the ``command_id``, so even an
   attempt that crashed half-way is applied at most once when retried).
4. The response, an ``audit_log`` row and a change notification commit together. A failed
   attempt releases the key for an immediate retry and is audited as an error.

Validator rejections (unauthorised approver, illegal stage) are decisions too: stored and
replayed as 409 ``command_rejected``.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import logging
import re
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Header, Path, Query, Request
from fastapi.responses import JSONResponse
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from relay.app.auth import CAPABILITY as AUTH_CAPABILITY
from relay.app.auth import Principal
from relay.app.errors import ErrorBody, HttpStatusError
from relay.app.state import AppState, StateDep, require
from relay.domain.enums import RequestStage, Role, Severity
from relay.domain.errors import (
    CapabilityUnavailable,
    Conflict,
    InvalidInput,
    NotFound,
    ProviderError,
    RelayError,
)
from relay.domain.ids import derive_key, request_hash
from relay.domain.jsontypes import JsonValue
from relay.domain.refs import ExternalRef
from relay.integrations.delivery.coverage import CHANNEL_CAPABILITY, undeliverable
from relay.policy import store as policy_store
from relay.storage import idempotency
from relay.storage.db import Connection, Database
from relay.storage.notify import Change, ChangeKind, notify_change
from relay.workflows.contracts import (
    ActorRef,
    ApprovalDecision,
    AssignVendorCommand,
    CancelCommand,
    CommandResult,
    EmergencyAck,
    RescheduleCommand,
    TimeWindow,
)

log = logging.getLogger(__name__)

IDEMPOTENCY_SCOPE = "operator"
COMMAND_LOCK = timedelta(seconds=30)
MAX_POLICY_BYTES = 256 * 1024
SNAPSHOT_TIMEOUT_S = 5.0
_KEY_PATTERN = re.compile(r"^[A-Za-z0-9._:\-]{1,128}$")
_YAML_TYPES = ("application/yaml", "application/x-yaml", "text/yaml", "text/x-yaml", "text/plain")

ERRORS: dict[int | str, dict[str, Any]] = {
    400: {"model": ErrorBody, "description": "Invalid input or missing Idempotency-Key"},
    401: {"model": ErrorBody, "description": "Missing or invalid bearer token"},
    403: {
        "model": ErrorBody,
        "description": "The token lacks a required role or carries no portfolio scope",
    },
    404: {"model": ErrorBody, "description": "Not found (or outside the token's portfolios)"},
    503: {"model": ErrorBody, "description": "A required capability is unavailable"},
}
COMMAND_ERRORS: dict[int | str, dict[str, Any]] = {
    **ERRORS,
    409: {
        "model": ErrorBody,
        "description": "Command rejected by the workflow (code command_rejected), the "
        "Idempotency-Key was reused with a different payload, or is in progress",
    },
}

# --- response and request models ---------------------------------------------------------------


class RequestSummaryOut(BaseModel):
    id: uuid.UUID
    portfolio: str
    workflow_id: str
    stage: str
    severity: str
    category: str
    title: str
    unit_ref: str
    property_ref: str
    tenant_party_id: uuid.UUID | None
    conversation_id: uuid.UUID | None
    assigned_vendor_ref: str | None
    scheduled_start: datetime | None
    scheduled_end: datetime | None
    duplicate_of: uuid.UUID | None
    flags: list[str]
    policy_version: int
    created_at: datetime
    updated_at: datetime
    closed_at: datetime | None


class RequestPage(BaseModel):
    items: list[RequestSummaryOut]
    next_cursor: str | None = Field(
        description="Pass as ``cursor`` to fetch the next page; null on the last page."
    )


class WindowOut(BaseModel):
    start: datetime
    end: datetime


class PendingActionOut(BaseModel):
    kind: str
    since: datetime
    deadline: datetime | None
    detail: str


class LiveStateOut(BaseModel):
    stage: str
    severity: str
    category: str
    pending: list[PendingActionOut]
    vendor_ref: str | None
    schedule: WindowOut | None
    flags: list[str]


class RequestDetailOut(BaseModel):
    request: RequestSummaryOut
    description: str
    source: Literal["workflow", "projection"]
    live: LiveStateOut | None
    live_unavailable_reason: str | None = None


class TimelineEntryOut(BaseModel):
    entry_id: str
    at: datetime
    kind: str
    actor: dict[str, Any]
    summary: str
    data: dict[str, Any]


class DecisionOut(BaseModel):
    id: uuid.UUID
    command_id: str
    kind: str
    outcome: str
    actor_kind: str
    actor_id: str
    actor_name: str
    actor_roles: list[str]
    reason: str | None
    amount_cents: int | None
    decided_at: datetime


class CommandOut(BaseModel):
    command_id: str
    accepted: bool
    stage: str
    message: str


class _Input(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ApprovalIn(_Input):
    approved: bool
    reason: str | None = Field(default=None, max_length=1000)
    approved_amount_cents: int | None = Field(default=None, ge=0)


class EmergencyAckIn(_Input):
    note: str | None = Field(default=None, max_length=1000)


class CancelIn(_Input):
    reason: str = Field(min_length=1, max_length=1000)
    notify_tenant: bool = True


class RescheduleIn(_Input):
    reason: str = Field(min_length=1, max_length=1000)


class WindowIn(_Input):
    start: AwareDatetime
    end: AwareDatetime

    @model_validator(mode="after")
    def _ordered(self) -> WindowIn:
        if self.end <= self.start:
            raise ValueError("end must be after start")
        return self


class AssignVendorIn(_Input):
    vendor_ref: str = Field(min_length=3, max_length=200)
    window: WindowIn | None = None
    quote_cents: int | None = Field(default=None, ge=0)

    @field_validator("vendor_ref")
    @classmethod
    def _ref(cls, value: str) -> str:
        ExternalRef.parse(value)
        return value


class EventOut(BaseModel):
    seq: int
    event_id: uuid.UUID
    kind: str
    channel: str
    actor: dict[str, Any]
    payload: dict[str, Any]
    occurred_at: datetime


class EventPage(BaseModel):
    items: list[EventOut]
    next_after_seq: int


class HandoffOut(BaseModel):
    """A conversation the automated assistant handed to staff (``handoff.requested``)."""

    event_id: uuid.UUID
    conversation_id: uuid.UUID
    portfolio: str
    reason: str
    occurred_at: datetime
    origin_address: str
    party_id: uuid.UUID | None
    party_name: str | None
    last_event_at: datetime
    """Latest activity in the conversation: later than ``occurred_at`` when the thread has
    moved on since the handoff."""


class HandoffPage(BaseModel):
    items: list[HandoffOut]
    next_cursor: str | None


class UndeliverableOut(BaseModel):
    portfolio: str
    channel: str
    pending: int
    oldest: datetime
    missing: list[str]
    """Settings that would make the channel available."""


class ActiveCallOut(BaseModel):
    id: uuid.UUID
    portfolio: str
    carrier: str
    carrier_call_id: str
    conversation_id: uuid.UUID | None
    from_address: str | None
    to_address: str | None
    started_at: datetime
    connected_at: datetime | None


class CapabilityOut(BaseModel):
    available: bool
    missing: list[str]
    detail: str | None = None
    """How an available capability is configured where that changes what it allows (for
    ``operator_auth``: whether tokens must carry a portfolio scope)."""


class PortfolioOut(BaseModel):
    id: uuid.UUID
    slug: str
    display_name: str
    active_policy_version: int | None


class PolicyVersionOut(BaseModel):
    version: int
    sha256: str
    published_by: str
    published_at: datetime
    is_active: bool
    activated_at: datetime | None
    activated_by: str | None


class PolicyPublishOut(PolicyVersionOut):
    created: bool


# --- helpers -------------------------------------------------------------------------------------


def _scope(principal: Principal) -> list[str] | None:
    return None if principal.portfolios is None else sorted(principal.portfolios)


def encode_cursor(created_at: datetime, request_id: uuid.UUID) -> str:
    raw = json.dumps([created_at.isoformat(), str(request_id)]).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, uuid.UUID]:
    malformed = InvalidInput("cursor is malformed", field_errors={"cursor": "malformed"})
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        at, rid = json.loads(base64.urlsafe_b64decode(padded.encode()))
        parsed = datetime.fromisoformat(at)
        request_id = uuid.UUID(rid)
    except (ValueError, TypeError, binascii.Error) as exc:
        raise malformed from exc
    if parsed.tzinfo is None:
        raise malformed
    return parsed, request_id


_REQUEST_COLUMNS = """
    r.id, p.slug AS portfolio, r.portfolio_id, r.workflow_id, r.stage, r.severity, r.category,
    r.title, r.description, r.unit_ref, r.property_ref, r.tenant_party_id, r.conversation_id,
    r.assigned_vendor_ref, r.scheduled_start, r.scheduled_end, r.duplicate_of, r.flags,
    r.policy_version, r.created_at, r.updated_at, r.closed_at
"""


def _summary(row: Any) -> RequestSummaryOut:
    return RequestSummaryOut(
        id=row["id"],
        portfolio=row["portfolio"],
        workflow_id=row["workflow_id"],
        stage=row["stage"],
        severity=row["severity"],
        category=row["category"],
        title=row["title"],
        unit_ref=row["unit_ref"],
        property_ref=row["property_ref"],
        tenant_party_id=row["tenant_party_id"],
        conversation_id=row["conversation_id"],
        assigned_vendor_ref=row["assigned_vendor_ref"],
        scheduled_start=row["scheduled_start"],
        scheduled_end=row["scheduled_end"],
        duplicate_of=row["duplicate_of"],
        flags=list(row["flags"] or []),
        policy_version=row["policy_version"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        closed_at=row["closed_at"],
    )


async def load_request(conn: Connection, request_id: uuid.UUID, principal: Principal) -> Any:
    row = await conn.fetchrow(
        f"""
        SELECT {_REQUEST_COLUMNS}
        FROM maintenance_requests r JOIN portfolios p ON p.id = r.portfolio_id
        WHERE r.id = $1
        """,  # noqa: S608 - constant column list
        request_id,
    )
    # Outside the caller's portfolios is indistinguishable from absent.
    if row is None or not principal.can_access(row["portfolio"]):
        raise NotFound(f"maintenance request {request_id} not found")
    return row


async def _portfolio(conn: Connection, slug: str, principal: Principal) -> uuid.UUID:
    pid: uuid.UUID | None = await conn.fetchval("SELECT id FROM portfolios WHERE slug = $1", slug)
    if pid is None or not principal.can_access(slug):
        raise NotFound(f"portfolio {slug!r} not found")
    return pid


async def write_audit(
    conn: Connection,
    principal: Principal,
    *,
    portfolio_id: uuid.UUID | None,
    action: str,
    target_kind: str,
    target_id: str,
    details: dict[str, JsonValue],
) -> None:
    actor = principal.actor
    await conn.execute(
        """
        INSERT INTO audit_log (portfolio_id, actor_kind, actor_id, action, target_kind,
                               target_id, details)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        """,
        portfolio_id,
        actor.kind.value,
        actor.id,
        action,
        target_kind,
        target_id,
        {**details, "actor_name": actor.display_name, "actor_roles": list(actor.roles)},
    )


def idempotency_key(value: str | None) -> str:
    if value is None:
        raise InvalidInput(
            "the Idempotency-Key header is required for this operation",
            field_errors={"Idempotency-Key": "required"},
        )
    if not _KEY_PATTERN.match(value):
        raise InvalidInput(
            "Idempotency-Key must be 1-128 characters of A-Z a-z 0-9 . _ : -",
            field_errors={"Idempotency-Key": "invalid"},
        )
    return value


Outcome = tuple[int, dict[str, JsonValue]]


async def _idempotent(
    state: AppState,
    principal: Principal,
    *,
    key: str | None,
    action: str,
    target_kind: str,
    target_id: str,
    portfolio_id: uuid.UUID,
    body: dict[str, JsonValue],
    execute: Callable[[str], Awaitable[Outcome]],
    change: Change | None,
) -> JSONResponse:
    raw_key = idempotency_key(key)
    command_id = derive_key("operator", action, target_id, raw_key)
    fingerprint = request_hash(
        {"action": action, "target": target_id, "actor": principal.actor.id, "body": body}
    )
    db: Database = state.rt().db
    async with db.transaction() as conn:
        begun = await idempotency.begin(
            conn, IDEMPOTENCY_SCOPE, command_id, fingerprint, lock_for=COMMAND_LOCK
        )
    if begun.state is idempotency.BeginState.COMPLETED:
        stored = begun.response
        assert isinstance(stored, dict)
        status = stored["status"]
        assert isinstance(status, int)
        return JSONResponse(
            stored["body"], status_code=status, headers={"Idempotent-Replayed": "true"}
        )
    if begun.state is idempotency.BeginState.BUSY:
        raise Conflict("a request with this Idempotency-Key is in progress; retry shortly")
    audit: dict[str, JsonValue] = {
        "command_id": command_id,
        "idempotency_key": raw_key,
        "request": body,
    }
    try:
        status, response = await execute(command_id)
    except Exception as exc:
        code = exc.code if isinstance(exc, RelayError) else "internal_error"
        async with db.transaction() as conn:
            # Release the lock so the client's retry (same key) runs again at once; the
            # command itself is idempotent on command_id.
            await conn.execute(
                "UPDATE idempotency_keys SET locked_until = now() "
                "WHERE scope = $1 AND key = $2 AND state = 'in_progress'",
                IDEMPOTENCY_SCOPE,
                command_id,
            )
            await write_audit(
                conn, principal, portfolio_id=portfolio_id, action=action,
                target_kind=target_kind, target_id=target_id,
                details={**audit, "outcome": "error", "error_code": code},
            )  # fmt: skip
        raise
    async with db.transaction() as conn:
        await idempotency.complete(
            conn, IDEMPOTENCY_SCOPE, command_id, {"status": status, "body": response}
        )
        await write_audit(
            conn, principal, portfolio_id=portfolio_id, action=action,
            target_kind=target_kind, target_id=target_id,
            details={**audit, "outcome": "ok" if status < 400 else "rejected", "status": status},
        )  # fmt: skip
        if change is not None:
            await notify_change(conn, change)
    return JSONResponse(response, status_code=status)


def _command_outcome(command_id: str, result: CommandResult) -> Outcome:
    if result.accepted:
        out = CommandOut(
            command_id=command_id, accepted=True, stage=result.stage, message=result.message
        )
        return 200, out.model_dump(mode="json")
    return 409, ErrorBody(
        code="command_rejected",
        message=result.message,
        details={"command_id": command_id, "accepted": False, "stage": result.stage},
    ).model_dump(mode="json")


# --- router --------------------------------------------------------------------------------------

IdemKey = Annotated[
    str | None,
    Header(
        alias="Idempotency-Key",
        description="Client-chosen key; a retry with the same key and body returns the "
        "original response and is applied at most once.",
    ),
]


Viewer = Annotated[Principal, Depends(require(action="reading operator data"))]
Approver = Annotated[
    Principal, Depends(require(Role.APPROVER, Role.ADMIN, action="deciding an approval"))
]
Responder = Annotated[
    Principal, Depends(require(Role.ON_CALL, Role.OPERATOR, action="acknowledging an emergency"))
]
OperatorRole = Annotated[Principal, Depends(require(Role.OPERATOR, action="this command"))]
Admin = Annotated[Principal, Depends(require(Role.ADMIN, action="managing policy"))]
Slug = Annotated[str, Path(pattern=r"^[a-z0-9][a-z0-9_-]{0,62}$")]


def operator_router() -> APIRouter:
    router = APIRouter(prefix="/v1", responses=ERRORS)

    @router.get(
        "/capabilities",
        tags=["system"],
        response_model=dict[str, CapabilityOut],
        response_model_exclude_none=True,
    )
    async def capabilities(state: StateDep, principal: Viewer) -> dict[str, CapabilityOut]:
        out = {
            name: CapabilityOut(available=st.available, missing=list(st.missing))
            for name, st in sorted(state.capabilities.items())
        }
        if state.verifier is not None and AUTH_CAPABILITY in out:
            out[AUTH_CAPABILITY].detail = state.verifier.describe_scope()
        # An unavailable channel that active policies route emergencies to is not just "off":
        # say which on-call routes it leaves without a deliverer.
        gaps = [
            g for g in await state.coverage.gaps(state.rt().db) if principal.can_access(g.portfolio)
        ]
        for channel, capability in CHANNEL_CAPABILITY.items():
            described = [g.describe() for g in gaps if g.channel is channel]
            if described and capability in out:
                out[capability].detail = "; ".join(described)
        return out

    @router.get("/portfolios", tags=["policy"], response_model=list[PortfolioOut])
    async def portfolios(state: StateDep, principal: Viewer) -> list[PortfolioOut]:
        async with state.rt().db.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT p.id, p.slug, p.display_name, v.version AS active
                FROM portfolios p
                LEFT JOIN policy_versions v ON v.portfolio_id = p.id AND v.is_active
                WHERE $1::text[] IS NULL OR p.slug = ANY($1)
                ORDER BY p.slug
                """,
                _scope(principal),
            )
        return [
            PortfolioOut(
                id=r["id"],
                slug=r["slug"],
                display_name=r["display_name"],
                active_policy_version=r["active"],
            )
            for r in rows
        ]

    @router.get("/requests", tags=["requests"], response_model=RequestPage)
    async def list_requests(
        state: StateDep,
        principal: Viewer,
        stage: Annotated[list[RequestStage] | None, Query()] = None,
        severity: Annotated[Severity | None, Query()] = None,
        unit: Annotated[str | None, Query(max_length=200)] = None,
        portfolio: Annotated[str | None, Query(max_length=63)] = None,
        open_only: Annotated[bool, Query(alias="open")] = False,
        cursor: Annotated[str | None, Query(max_length=200)] = None,
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
    ) -> RequestPage:
        after = decode_cursor(cursor) if cursor else None
        async with state.rt().db.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT {_REQUEST_COLUMNS}
                FROM maintenance_requests r JOIN portfolios p ON p.id = r.portfolio_id
                WHERE ($1::text[] IS NULL OR p.slug = ANY($1))
                  AND ($2::text[] IS NULL OR r.stage = ANY($2))
                  AND ($3::text IS NULL OR r.severity = $3)
                  AND ($4::text IS NULL OR r.unit_ref = $4)
                  AND ($5::text IS NULL OR p.slug = $5)
                  AND (NOT $6 OR r.closed_at IS NULL)
                  AND ($7::timestamptz IS NULL OR (r.created_at, r.id) < ($7, $8))
                ORDER BY r.created_at DESC, r.id DESC
                LIMIT $9
                """,  # noqa: S608 - constant column list
                _scope(principal),
                [s.value for s in stage] if stage else None,
                severity.value if severity else None,
                unit,
                portfolio,
                open_only,
                after[0] if after else None,
                after[1] if after else None,
                limit + 1,
            )
        items = [_summary(r) for r in rows[:limit]]
        more = len(rows) > limit
        next_cursor = encode_cursor(items[-1].created_at, items[-1].id) if more else None
        return RequestPage(items=items, next_cursor=next_cursor)

    @router.get("/requests/{request_id}", tags=["requests"], response_model=RequestDetailOut)
    async def get_request(
        state: StateDep, principal: Viewer, request_id: uuid.UUID
    ) -> RequestDetailOut:
        rt = state.rt()
        async with rt.db.acquire() as conn:
            row = await load_request(conn, request_id, principal)
        summary = _summary(row)
        if _terminal(row["stage"]):
            return RequestDetailOut(
                request=summary, description=row["description"], source="projection", live=None
            )
        try:
            snap = await _with_timeout(rt.gateway.snapshot(str(request_id)))
        except (NotFound, CapabilityUnavailable, ProviderError, TimeoutError) as exc:
            reason = exc.code if isinstance(exc, RelayError) else "timeout"
            return RequestDetailOut(
                request=summary,
                description=row["description"],
                source="projection",
                live=None,
                live_unavailable_reason=reason,
            )
        live = LiveStateOut(
            stage=snap.stage,
            severity=snap.severity,
            category=snap.category,
            pending=[
                PendingActionOut(kind=p.kind, since=p.since, deadline=p.deadline, detail=p.detail)
                for p in snap.pending
            ],
            vendor_ref=snap.vendor_ref,
            schedule=WindowOut(start=snap.schedule.start, end=snap.schedule.end)
            if snap.schedule
            else None,
            flags=list(snap.flags),
        )
        return RequestDetailOut(
            request=summary, description=row["description"], source="workflow", live=live
        )

    @router.get(
        "/requests/{request_id}/timeline",
        tags=["requests"],
        response_model=list[TimelineEntryOut],
    )
    async def timeline(
        state: StateDep, principal: Viewer, request_id: uuid.UUID
    ) -> list[TimelineEntryOut]:
        async with state.rt().db.acquire() as conn:
            await load_request(conn, request_id, principal)
            rows = await conn.fetch(
                "SELECT entry_id, at, kind, actor, summary, data FROM request_timeline "
                "WHERE request_id = $1 ORDER BY at, entry_id",
                request_id,
            )
        return [
            TimelineEntryOut(
                entry_id=r["entry_id"],
                at=r["at"],
                kind=r["kind"],
                actor=dict(r["actor"]),
                summary=r["summary"],
                data=dict(r["data"]),
            )
            for r in rows
        ]

    @router.get(
        "/requests/{request_id}/decisions", tags=["requests"], response_model=list[DecisionOut]
    )
    async def decisions(
        state: StateDep, principal: Viewer, request_id: uuid.UUID
    ) -> list[DecisionOut]:
        async with state.rt().db.acquire() as conn:
            await load_request(conn, request_id, principal)
            rows = await conn.fetch(
                """
                SELECT id, command_id, kind, outcome, actor_kind, actor_id, actor_name,
                       actor_roles, reason, amount_cents, decided_at
                FROM decisions WHERE request_id = $1 ORDER BY decided_at, id
                """,
                request_id,
            )
        return [DecisionOut(**{**dict(r), "actor_roles": list(r["actor_roles"])}) for r in rows]

    # --- commands --------------------------------------------------------------------------

    async def command(
        state: AppState,
        principal: Principal,
        request_id: uuid.UUID,
        action: str,
        key: str | None,
        body: BaseModel,
        run: Callable[[str, ActorRef], Awaitable[CommandResult]],
    ) -> JSONResponse:
        async with state.rt().db.acquire() as conn:
            row = await load_request(conn, request_id, principal)
        actor = ActorRef.from_actor(principal.actor)

        async def execute(command_id: str) -> Outcome:
            return _command_outcome(command_id, await run(command_id, actor))

        return await _idempotent(
            state,
            principal,
            key=key,
            action=action,
            target_kind="maintenance_request",
            target_id=str(request_id),
            portfolio_id=row["portfolio_id"],
            body=body.model_dump(mode="json"),
            execute=execute,
            change=Change(
                ChangeKind.REQUEST, row["portfolio_id"], str(request_id), {"action": action}
            ),
        )

    @router.post(
        "/requests/{request_id}/approval",
        tags=["commands"],
        response_model=CommandOut,
        responses=COMMAND_ERRORS,
    )
    async def approval(
        state: StateDep,
        principal: Approver,
        request_id: uuid.UUID,
        body: ApprovalIn,
        key: IdemKey = None,
    ) -> JSONResponse:
        gateway = state.rt().gateway
        return await command(
            state, principal, request_id, "approval", key, body,
            lambda cid, actor: gateway.decide_approval(
                str(request_id),
                ApprovalDecision(cid, body.approved, actor, body.reason,
                                 body.approved_amount_cents),
            ),
        )  # fmt: skip

    @router.post(
        "/requests/{request_id}/emergency-ack",
        tags=["commands"],
        response_model=CommandOut,
        responses=COMMAND_ERRORS,
    )
    async def emergency_ack(
        state: StateDep,
        principal: Responder,
        request_id: uuid.UUID,
        body: EmergencyAckIn,
        key: IdemKey = None,
    ) -> JSONResponse:
        gateway = state.rt().gateway
        return await command(
            state, principal, request_id, "emergency_ack", key, body,
            lambda cid, actor: gateway.acknowledge_emergency(
                str(request_id), EmergencyAck(cid, actor, body.note)
            ),
        )  # fmt: skip

    @router.post(
        "/requests/{request_id}/cancel",
        tags=["commands"],
        response_model=CommandOut,
        responses=COMMAND_ERRORS,
    )
    async def cancel(
        state: StateDep,
        principal: OperatorRole,
        request_id: uuid.UUID,
        body: CancelIn,
        key: IdemKey = None,
    ) -> JSONResponse:
        gateway = state.rt().gateway
        return await command(
            state, principal, request_id, "cancel", key, body,
            lambda cid, actor: gateway.cancel(
                str(request_id), CancelCommand(cid, actor, body.reason, body.notify_tenant)
            ),
        )  # fmt: skip

    @router.post(
        "/requests/{request_id}/reschedule",
        tags=["commands"],
        response_model=CommandOut,
        responses=COMMAND_ERRORS,
    )
    async def reschedule(
        state: StateDep,
        principal: OperatorRole,
        request_id: uuid.UUID,
        body: RescheduleIn,
        key: IdemKey = None,
    ) -> JSONResponse:
        gateway = state.rt().gateway
        return await command(
            state, principal, request_id, "reschedule", key, body,
            lambda cid, actor: gateway.reschedule(
                str(request_id), RescheduleCommand(cid, actor, body.reason)
            ),
        )  # fmt: skip

    @router.post(
        "/requests/{request_id}/assign-vendor",
        tags=["commands"],
        response_model=CommandOut,
        responses=COMMAND_ERRORS,
    )
    async def assign_vendor(
        state: StateDep,
        principal: OperatorRole,
        request_id: uuid.UUID,
        body: AssignVendorIn,
        key: IdemKey = None,
    ) -> JSONResponse:
        gateway = state.rt().gateway
        window = TimeWindow(body.window.start, body.window.end) if body.window else None
        return await command(
            state, principal, request_id, "assign_vendor", key, body,
            lambda cid, actor: gateway.assign_vendor(
                str(request_id),
                AssignVendorCommand(cid, actor, body.vendor_ref, window, body.quote_cents),
            ),
        )  # fmt: skip

    # --- conversations and calls ---------------------------------------------------------------

    @router.get(
        "/conversations/{conversation_id}/events", tags=["conversations"], response_model=EventPage
    )
    async def conversation_events(
        state: StateDep,
        principal: Viewer,
        conversation_id: uuid.UUID,
        after_seq: Annotated[int, Query(ge=0)] = 0,
        limit: Annotated[int, Query(ge=1, le=500)] = 200,
    ) -> EventPage:
        async with state.rt().db.acquire() as conn:
            slug = await conn.fetchval(
                "SELECT p.slug FROM conversations c JOIN portfolios p ON p.id = c.portfolio_id "
                "WHERE c.id = $1",
                conversation_id,
            )
            if slug is None or not principal.can_access(slug):
                raise NotFound(f"conversation {conversation_id} not found")
            rows = await conn.fetch(
                """
                SELECT seq, event_id, kind, channel, actor, payload, occurred_at
                FROM conversation_events WHERE conversation_id = $1 AND seq > $2
                ORDER BY seq LIMIT $3
                """,
                conversation_id,
                after_seq,
                limit,
            )
        items = [
            EventOut(
                seq=r["seq"],
                event_id=r["event_id"],
                kind=r["kind"],
                channel=r["channel"],
                actor=dict(r["actor"]),
                payload=dict(r["payload"]),
                occurred_at=r["occurred_at"],
            )
            for r in rows
        ]
        return EventPage(items=items, next_after_seq=items[-1].seq if items else after_seq)

    @router.get("/handoffs", tags=["conversations"], response_model=HandoffPage)
    async def handoffs(
        state: StateDep,
        principal: Viewer,
        since_hours: Annotated[int, Query(ge=1, le=24 * 30)] = 72,
        portfolio: Annotated[str | None, Query(max_length=63)] = None,
        cursor: Annotated[str | None, Query(max_length=200)] = None,
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
    ) -> HandoffPage:
        """Conversations handed to staff, newest first: holding replies sent while the
        assistant was unavailable, callback requests, and emergencies whose maintenance
        request is still owed. Each one also notified the policy's escalation contact."""
        after = decode_cursor(cursor) if cursor else None
        async with state.rt().db.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT e.event_id, e.conversation_id, p.slug, e.payload->>'reason' AS reason,
                       e.occurred_at, c.origin_address, c.party_id, pa.display_name,
                       c.last_event_at
                FROM conversation_events e
                JOIN conversations c ON c.id = e.conversation_id
                JOIN portfolios p ON p.id = c.portfolio_id
                LEFT JOIN parties pa ON pa.id = c.party_id
                WHERE e.kind = 'handoff.requested'
                  AND e.occurred_at >= now() - make_interval(hours => $1)
                  AND ($2::text[] IS NULL OR p.slug = ANY($2))
                  AND ($3::text IS NULL OR p.slug = $3)
                  AND ($4::timestamptz IS NULL OR (e.occurred_at, e.event_id) < ($4, $5))
                ORDER BY e.occurred_at DESC, e.event_id DESC
                LIMIT $6
                """,
                since_hours,
                _scope(principal),
                portfolio,
                after[0] if after else None,
                after[1] if after else None,
                limit + 1,
            )
        items = [
            HandoffOut(
                event_id=r["event_id"],
                conversation_id=r["conversation_id"],
                portfolio=r["slug"],
                reason=r["reason"] or "",
                occurred_at=r["occurred_at"],
                origin_address=r["origin_address"],
                party_id=r["party_id"],
                party_name=r["display_name"],
                last_event_at=r["last_event_at"],
            )
            for r in rows[:limit]
        ]
        more = len(rows) > limit
        next_cursor = encode_cursor(items[-1].occurred_at, items[-1].event_id) if more else None
        return HandoffPage(items=items, next_cursor=next_cursor)

    @router.get("/delivery/undeliverable", tags=["system"], response_model=list[UndeliverableOut])
    async def undeliverable_messages(state: StateDep, principal: Viewer) -> list[UndeliverableOut]:
        """Outbound messages waiting on a channel this deployment has no provider for (for
        example pages while no paging target is configured), per portfolio, oldest first.
        They are delivered if the provider is configured later."""
        channels = state.coverage.unavailable
        async with state.rt().db.acquire() as conn:
            rows = await undeliverable(conn, list(channels), portfolios=_scope(principal))
        return [
            UndeliverableOut(
                portfolio=r.portfolio,
                channel=r.channel.value,
                pending=r.pending,
                oldest=r.oldest,
                missing=list(channels.get(r.channel, ())),
            )
            for r in rows
        ]

    @router.get("/calls/active", tags=["conversations"], response_model=list[ActiveCallOut])
    async def active_calls(state: StateDep, principal: Viewer) -> list[ActiveCallOut]:
        async with state.rt().db.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT c.id, p.slug, c.carrier, c.carrier_call_id, c.conversation_id,
                       c.from_address, c.to_address, c.started_at, c.connected_at
                FROM call_sessions c JOIN portfolios p ON p.id = c.portfolio_id
                WHERE c.ended_at IS NULL AND ($1::text[] IS NULL OR p.slug = ANY($1))
                ORDER BY c.started_at DESC LIMIT 500
                """,
                _scope(principal),
            )
        return [
            ActiveCallOut(
                id=r["id"],
                portfolio=r["slug"],
                carrier=r["carrier"],
                carrier_call_id=r["carrier_call_id"],
                conversation_id=r["conversation_id"],
                from_address=r["from_address"],
                to_address=r["to_address"],
                started_at=r["started_at"],
                connected_at=r["connected_at"],
            )
            for r in rows
        ]

    # --- policy ----------------------------------------------------------------------------------

    @router.get(
        "/portfolios/{slug}/policies", tags=["policy"], response_model=list[PolicyVersionOut]
    )
    async def list_policies(
        state: StateDep, principal: Viewer, slug: Slug
    ) -> list[PolicyVersionOut]:
        async with state.rt().db.acquire() as conn:
            pid = await _portfolio(conn, slug, principal)
            rows = await conn.fetch(
                """
                SELECT version, sha256, published_by, published_at, is_active, activated_at,
                       activated_by
                FROM policy_versions WHERE portfolio_id = $1 ORDER BY version DESC
                """,
                pid,
            )
        return [PolicyVersionOut(**dict(r)) for r in rows]

    @router.post(
        "/portfolios/{slug}/policies",
        tags=["policy"],
        response_model=PolicyPublishOut,
        status_code=201,
        responses={
            **COMMAND_ERRORS,
            200: {"model": PolicyPublishOut, "description": "Identical document already published"},
            413: {"model": ErrorBody, "description": "Document too large"},
            415: {"model": ErrorBody, "description": "Body is not YAML"},
            422: {"model": ErrorBody, "description": "Policy failed validation"},
        },
        openapi_extra={
            "requestBody": {
                "required": True,
                "content": {"application/yaml": {"schema": {"type": "string"}}},
                "description": "Policy document (relay.policy/v1 YAML).",
            }
        },
    )
    async def publish_policy(
        request: Request,
        state: StateDep,
        principal: Admin,
        slug: Slug,
        activate: Annotated[bool, Query()] = False,
        key: IdemKey = None,
    ) -> JSONResponse:
        text = await _yaml_body(request)
        rt = state.rt()
        async with rt.db.acquire() as conn:
            pid = await _portfolio(conn, slug, principal)

        async def execute(_command_id: str) -> Outcome:
            async with rt.db.transaction() as conn:
                version, created = await policy_store.publish(
                    conn, pid, text, published_by=f"oidc:{principal.actor.id}", activate=activate
                )
                row = await conn.fetchrow(
                    "SELECT activated_at, activated_by FROM policy_versions "
                    "WHERE portfolio_id = $1 AND version = $2",
                    pid,
                    version.version,
                )
            rt.policies.invalidate(pid)
            out = PolicyPublishOut(
                version=version.version,
                sha256=version.sha256,
                published_by=version.published_by,
                published_at=version.published_at,
                is_active=version.is_active,
                activated_at=row["activated_at"],
                activated_by=row["activated_by"],
                created=created,
            )
            return (201 if created else 200), out.model_dump(mode="json")

        return await _idempotent(
            state,
            principal,
            key=key,
            action="policy_publish",
            target_kind="portfolio",
            target_id=slug,
            portfolio_id=pid,
            body={"sha256_of_body": request_hash(text), "activate": activate},
            execute=execute,
            change=Change(ChangeKind.POLICY, pid, slug, {"action": "publish"}),
        )

    @router.post(
        "/portfolios/{slug}/policies/{version}/activate",
        tags=["policy"],
        response_model=PolicyVersionOut,
        responses=COMMAND_ERRORS,
    )
    async def activate_policy(
        state: StateDep,
        principal: Admin,
        slug: Slug,
        version: Annotated[int, Path(ge=1)],
        key: IdemKey = None,
    ) -> JSONResponse:
        rt = state.rt()
        async with rt.db.acquire() as conn:
            pid = await _portfolio(conn, slug, principal)

        async def execute(_command_id: str) -> Outcome:
            async with rt.db.transaction() as conn:
                await conn.execute("SELECT 1 FROM portfolios WHERE id = $1 FOR UPDATE", pid)
                await policy_store.activate_version(
                    conn, pid, version, activated_by=f"oidc:{principal.actor.id}"
                )
                row = await conn.fetchrow(
                    """
                    SELECT version, sha256, published_by, published_at, is_active,
                           activated_at, activated_by
                    FROM policy_versions WHERE portfolio_id = $1 AND version = $2
                    """,
                    pid,
                    version,
                )
            rt.policies.invalidate(pid)
            return 200, PolicyVersionOut(**dict(row)).model_dump(mode="json")

        return await _idempotent(
            state,
            principal,
            key=key,
            action="policy_activate",
            target_kind="portfolio",
            target_id=f"{slug}/v{version}",
            portfolio_id=pid,
            body={"version": version},
            execute=execute,
            change=Change(ChangeKind.POLICY, pid, slug, {"action": "activate", "version": version}),
        )

    return router


def _terminal(stage: str) -> bool:
    try:
        return RequestStage(stage).is_terminal
    except ValueError:
        return False


async def _with_timeout[T](aw: Awaitable[T]) -> T:
    async with asyncio.timeout(SNAPSHOT_TIMEOUT_S):
        return await aw


async def _yaml_body(request: Request) -> str:
    content_type = request.headers.get("content-type", "").split(";")[0].strip().lower()
    if content_type not in _YAML_TYPES:
        raise HttpStatusError(415, "unsupported_media_type", "send the policy as application/yaml")
    declared = request.headers.get("content-length")
    if declared is not None and declared.isdigit() and int(declared) > MAX_POLICY_BYTES:
        raise HttpStatusError(413, "payload_too_large", "policy documents are limited to 256 KiB")
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > MAX_POLICY_BYTES:
            raise HttpStatusError(
                413, "payload_too_large", "policy documents are limited to 256 KiB"
            )
        chunks.append(chunk)
    try:
        return b"".join(chunks).decode("utf-8")
    except UnicodeDecodeError as exc:
        raise InvalidInput("policy document must be UTF-8") from exc


__all__ = ["operator_router"]
