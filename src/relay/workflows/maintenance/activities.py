"""Activities of the maintenance workflow: every side effect the workflow causes.

Each activity is safe to execute more than once with the same input (Temporal retries
activities, and an attempt can time out after it took effect):

* projections are whole-row upserts guarded by ``updated_at`` (workflow time); timeline rows
  have deterministic ``entry_id``s; flags only ever accumulate;
* decisions are keyed by ``command_id``;
* outbound messages enter the outbox with keys ``derive_key(kind, workflow_id, step,
  recipient, attempt)``;
* prompt and offer ids are UUIDv5 values derived from their idempotency keys;
* PMS creates and updates are guarded by ``relay.storage.idempotency`` (scope ``pms``) and
  pass the same key to the adapter as the PMS-side marker, so a crash between "created at
  the PMS" and "recorded locally" is reconciled by the adapter's marker search.

Errors: ``InvalidInput``, ``AuthorizationError``, ``NotFound`` and payload validation errors
are non-retryable (the workflow's retry policies name them); provider errors keep the
provider's ``retryable`` flag.
"""

from __future__ import annotations

import dataclasses
import hashlib
import uuid
from collections.abc import Awaitable, Callable, Sequence
from datetime import timedelta
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from temporalio import activity
from temporalio.exceptions import ApplicationError

from relay.domain.enums import IssueCategory, OutboxChannel, Severity
from relay.domain.errors import CapabilityUnavailable, ProviderError, RelayError
from relay.domain.ids import derive_key, request_hash
from relay.domain.refs import ExternalRef
from relay.integrations.delivery.paging import EVENT_ACTION_DETAIL
from relay.integrations.delivery.protocol import (
    EmailPayload,
    NewOutboxMessage,
    PagePayload,
    SmsPayload,
)
from relay.integrations.pms.protocol import (
    PropertyManagementSystem,
    ServiceRequestDraft,
    WorkOrderDraft,
    WorkStatus,
    WorkUpdate,
)
from relay.policy import store as policy_store
from relay.policy.calendar import in_quiet_hours, quiet_hours_end
from relay.policy.loader import policy_document
from relay.policy.model import Policy
from relay.storage import idempotency, outbox
from relay.storage.db import Connection, Database
from relay.storage.notify import Change, ChangeKind, notify_change
from relay.workflows.contracts import IssueClassifier
from relay.workflows.maintenance.models import (
    ACTIVITY_CLASSIFY_ISSUE,
    ACTIVITY_CREATE_VENDOR_OFFER,
    ACTIVITY_DETECT_DUPLICATE,
    ACTIVITY_ENQUEUE_MESSAGES,
    ACTIVITY_EXPIRE_OFFER,
    ACTIVITY_ISSUE_PROMPT,
    ACTIVITY_LOAD_POLICY,
    ACTIVITY_PMS_CREATE_SERVICE_REQUEST,
    ACTIVITY_PMS_CREATE_WORK_ORDER,
    ACTIVITY_PMS_UPDATE,
    ACTIVITY_PROJECT,
    ACTIVITY_RECORD_DECISION,
    ACTIVITY_WITHDRAW_PROMPTS,
    ClassifyInput,
    ClassifyResult,
    DecisionRecord,
    DuplicateCheck,
    DuplicateFound,
    LoadPolicyInput,
    MessageBatch,
    OfferClose,
    OfferCreated,
    OfferSpec,
    OutboundMessage,
    PartyRef,
    PmsResult,
    PmsServiceRequest,
    PmsUpdate,
    PmsWorkOrder,
    Projection,
    PromptSpec,
    WithdrawPrompts,
)

_ID_NAMESPACE = uuid.UUID("6f1c3a52-6a0e-4c35-9a7e-0d9b1f8e2c41")
_PMS_SCOPE = "pms"
_PMS_LOCK = timedelta(minutes=2)
_CODE_ATTEMPTS = 50
_TERMINAL_STAGES = ("closed", "cancelled", "rejected", "merged")
_DEDUPE_FLAG = "dedupe_registered"
_SELECT_OFFER = (
    "SELECT id, code FROM vendor_offers WHERE request_id = $1 AND vendor_ref = $2 AND round = $3"
)


def derived_uuid(key: str) -> uuid.UUID:
    """Stable id for a row whose identity is an idempotency key."""
    return uuid.uuid5(_ID_NAMESPACE, key)


def offer_code(request_id: str, vendor_ref: str, round_: int, salt: int = 0) -> str:
    """Four-digit reply code derived from (request, vendor, round); ``salt`` moves to the
    next candidate when the vendor already has an open offer with the same code."""
    key = derive_key("offer_code", request_id, vendor_ref, round_, salt)
    return f"{int(hashlib.sha256(key.encode()).hexdigest(), 16) % 9000 + 1000}"


def _provider_failure(exc: ProviderError) -> ApplicationError:
    return ApplicationError(exc.message, type=type(exc).__name__, non_retryable=not exc.retryable)


class PolicySource(Protocol):
    async def get(self, portfolio_id: uuid.UUID, version: int) -> Policy: ...


class DatabasePolicySource:
    """Reads published policy versions from ``policy_versions``."""

    def __init__(self, db: Database) -> None:
        self._db = db

    async def get(self, portfolio_id: uuid.UUID, version: int) -> Policy:
        async with self._db.acquire() as conn:
            return (await policy_store.get_version(conn, portfolio_id, version)).policy


class MaintenanceActivities:
    def __init__(
        self,
        db: Database,
        *,
        policies: PolicySource,
        pms: PropertyManagementSystem | None,
        classifier: IssueClassifier | None,
    ) -> None:
        self._db = db
        self._policies = policies
        self._pms = pms
        self._classifier = classifier
        # Policy versions are immutable, so the cache never needs invalidation.
        self._policy_cache: dict[tuple[str, int], dict[str, Any]] = {}

    def all(self) -> Sequence[Callable[..., Any]]:
        return [
            self.load_policy,
            self.project,
            self.record_decision,
            self.detect_duplicate,
            self.enqueue_messages,
            self.issue_prompt,
            self.withdraw_prompts,
            self.create_vendor_offer,
            self.expire_offer,
            self.pms_create_service_request,
            self.pms_create_work_order,
            self.pms_update,
            self.classify_issue,
        ]

    # ---- policy -----------------------------------------------------------------------------

    @activity.defn(name=ACTIVITY_LOAD_POLICY)
    async def load_policy(self, inp: LoadPolicyInput) -> dict[str, Any]:
        key = (inp.portfolio_id, inp.version)
        cached = self._policy_cache.get(key)
        if cached is None:
            policy = await self._policies.get(uuid.UUID(inp.portfolio_id), inp.version)
            cached = policy_document(policy)
            self._policy_cache[key] = cached
        return cached

    # ---- projection and decisions -------------------------------------------------------------

    @activity.defn(name=ACTIVITY_PROJECT)
    async def project(self, p: Projection) -> None:
        async with self._db.transaction() as conn:
            await _upsert_projection(conn, p)
            if p.entries:
                await conn.executemany(
                    """
                    INSERT INTO request_timeline
                        (request_id, entry_id, at, kind, actor, summary, data)
                    VALUES ($1, $2, $3, $4, $5, $6, $7)
                    ON CONFLICT (request_id, entry_id) DO NOTHING
                    """,
                    [
                        (
                            uuid.UUID(p.request_id),
                            e.entry_id,
                            e.at,
                            e.kind,
                            {
                                "kind": e.actor.kind,
                                "id": e.actor.id,
                                "display_name": e.actor.display_name,
                                "roles": list(e.actor.roles),
                            },
                            e.summary,
                            e.data,
                        )
                        for e in p.entries
                    ],
                )
            await notify_change(
                conn,
                Change(
                    ChangeKind.REQUEST, uuid.UUID(p.portfolio_id), p.request_id, {"stage": p.stage}
                ),
            )

    @activity.defn(name=ACTIVITY_RECORD_DECISION)
    async def record_decision(self, d: DecisionRecord) -> None:
        async with self._db.transaction() as conn:
            await conn.execute(
                """
                INSERT INTO decisions (id, request_id, command_id, kind, outcome, actor_kind,
                                       actor_id, actor_name, actor_roles, reason, amount_cents,
                                       decided_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
                ON CONFLICT (command_id) DO NOTHING
                """,
                derived_uuid(f"decision/{d.command_id}"),
                uuid.UUID(d.request_id),
                d.command_id,
                d.kind,
                d.outcome,
                d.actor.kind,
                d.actor.id,
                d.actor.display_name or d.actor.id,
                list(d.actor.roles),
                d.reason,
                d.amount_cents,
                d.decided_at,
            )
            portfolio = await conn.fetchval(
                "SELECT portfolio_id FROM maintenance_requests WHERE id = $1",
                uuid.UUID(d.request_id),
            )
            await notify_change(
                conn, Change(ChangeKind.REQUEST, portfolio, d.request_id, {"decision": d.kind})
            )

    @activity.defn(name=ACTIVITY_DETECT_DUPLICATE)
    async def detect_duplicate(self, check: DuplicateCheck) -> DuplicateFound | None:
        """Serialise duplicate detection per unit: under a transaction-scoped advisory lock,
        register this request (flag ``dedupe_registered``) and look for an open,
        already-registered request for the same unit and job that is at least as severe.

        Two concurrent reports for one unit therefore yield exactly one open request: the
        first to take the lock registers and finds nothing; the second finds the first.
        A more severe report is never merged into a less severe one; among candidates the
        most severe, then the oldest, wins.
        """
        p = check.projection
        rank = {"routine": 0, "urgent": 1, "emergency": 2}
        async with self._db.transaction() as conn:
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtext($1))", f"{p.portfolio_id}|{p.unit_ref}"
            )
            await _upsert_projection(conn, p, extra_flags=[_DEDUPE_FLAG])
            row = await conn.fetchrow(
                """
                SELECT id, workflow_id FROM maintenance_requests
                WHERE portfolio_id = $1 AND unit_ref = $2 AND id <> $3
                  AND closed_at IS NULL AND duplicate_of IS NULL
                  AND stage <> ALL($4::text[])
                  AND category = ANY($5::text[])
                  AND $6 = ANY(flags)
                  AND (CASE severity WHEN 'routine' THEN 0 WHEN 'urgent' THEN 1 ELSE 2 END) >= $7
                ORDER BY (CASE severity WHEN 'routine' THEN 0 WHEN 'urgent' THEN 1 ELSE 2 END) DESC,
                         created_at, id
                LIMIT 1
                """,
                uuid.UUID(p.portfolio_id),
                p.unit_ref,
                uuid.UUID(p.request_id),
                list(_TERMINAL_STAGES),
                check.categories,
                _DEDUPE_FLAG,
                rank[p.severity],
            )
            if row is None:
                return None
            # duplicate_of is written by the workflow's next projection, after the merge
            # signal reached the other request.
            return DuplicateFound(str(row["id"]), str(row["workflow_id"]))

    # ---- messages and prompts ------------------------------------------------------------------

    @activity.defn(name=ACTIVITY_ENQUEUE_MESSAGES)
    async def enqueue_messages(self, batch: MessageBatch) -> int:
        """Insert every message of the batch in one transaction; returns how many rows were
        new. Non-urgent messages composed during quiet hours are deferred to their end."""
        tz = ZoneInfo(batch.timezone)
        deferred_until = None
        if batch.quiet_hours and in_quiet_hours(batch.at, batch.quiet_hours, tz):
            deferred_until = quiet_hours_end(batch.at, batch.quiet_hours, tz)
        created = 0
        async with self._db.transaction() as conn:
            for m in batch.messages:
                message = _outbox_message(batch, m, None if m.urgent else deferred_until)
                result = await outbox.enqueue(conn, message)
                created += int(result.created)
            if created:
                await notify_change(
                    conn,
                    Change(ChangeKind.OUTBOX, uuid.UUID(batch.portfolio_id), batch.request_id),
                )
        return created

    @activity.defn(name=ACTIVITY_ISSUE_PROMPT)
    async def issue_prompt(self, spec: PromptSpec) -> str | None:
        """Open a ``pending_prompts`` row; returns its id, or ``None`` when the party cannot
        be identified (no party id and no external reference), in which case replies cannot
        be routed to the prompt and the workflow flags the request."""
        key = derive_key("prompt", spec.workflow_id, spec.step, spec.kind)
        prompt_id = derived_uuid(key)
        options = [
            {"label": str(i + 1), "start": w.start.isoformat(), "end": w.end.isoformat()}
            for i, w in enumerate(spec.options)
        ]
        async with self._db.transaction() as conn:
            party_id = await _ensure_party(conn, uuid.UUID(spec.portfolio_id), spec.party)
            if party_id is None:
                return None
            await conn.execute(
                """
                INSERT INTO pending_prompts (id, portfolio_id, conversation_id, party_id,
                                             request_id, kind, code, options, expires_at,
                                             idempotency_key)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                ON CONFLICT (idempotency_key) DO NOTHING
                """,
                prompt_id,
                uuid.UUID(spec.portfolio_id),
                uuid.UUID(spec.conversation_id) if spec.conversation_id else None,
                party_id,
                uuid.UUID(spec.request_id),
                spec.kind,
                spec.code,
                options if spec.kind in ("slot_selection", "vendor_offer") else [],
                spec.expires_at,
                key,
            )
        return str(prompt_id)

    @activity.defn(name=ACTIVITY_WITHDRAW_PROMPTS)
    async def withdraw_prompts(self, w: WithdrawPrompts) -> int:
        ids = [uuid.UUID(x) for x in w.prompt_ids] if w.prompt_ids is not None else None
        async with self._db.transaction() as conn:
            status = await conn.execute(
                """
                UPDATE pending_prompts SET resolved_at = $2, resolution = $3
                WHERE request_id = $1 AND resolved_at IS NULL
                  AND ($4::uuid[] IS NULL OR id = ANY($4::uuid[]))
                """,
                uuid.UUID(w.request_id),
                w.at,
                {"withdrawn": w.reason},
                ids,
            )
        return int(status.split()[-1])

    # ---- vendor offers -------------------------------------------------------------------------

    @activity.defn(name=ACTIVITY_CREATE_VENDOR_OFFER)
    async def create_vendor_offer(self, spec: OfferSpec) -> OfferCreated:
        portfolio = uuid.UUID(spec.portfolio_id)
        request = uuid.UUID(spec.request_id)
        vendor = await self._vendor_party(portfolio, spec.vendor_ref)
        async with self._db.transaction() as conn:
            if vendor.party_id is None and vendor.external_ref is not None:
                party_id = await _ensure_party(conn, portfolio, vendor)
                vendor.party_id = str(party_id) if party_id else None
            row = await conn.fetchrow(
                _SELECT_OFFER,
                request,
                spec.vendor_ref,
                spec.round,
            )
            if row is None:
                code = await _free_code(conn, spec)
                offer_id = derived_uuid(
                    derive_key("offer", spec.request_id, spec.vendor_ref, spec.round)
                )
                await conn.execute(
                    """
                    INSERT INTO vendor_offers (id, request_id, vendor_ref, round, code, offered_at,
                                               expires_at)
                    VALUES ($1, $2, $3, $4, $5, $6, $7)
                    ON CONFLICT (request_id, vendor_ref, round) DO NOTHING
                    """,
                    offer_id,
                    request,
                    spec.vendor_ref,
                    spec.round,
                    code,
                    spec.offered_at,
                    spec.expires_at,
                )
                row = await conn.fetchrow(
                    _SELECT_OFFER,
                    request,
                    spec.vendor_ref,
                    spec.round,
                )
        return OfferCreated(
            offer_id=str(row["id"]),
            code=str(row["code"]),
            vendor=vendor,
            reachable=bool(vendor.phone or vendor.email),
        )

    async def _vendor_party(self, portfolio: uuid.UUID, vendor_ref: str) -> PartyRef:
        """Vendor contact from the identity cache, else from the PMS; a vendor with no known
        contact is returned unreachable rather than failing the activity."""
        async with self._db.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT p.id, p.display_name,
                  (SELECT address FROM contact_points c WHERE c.party_id = p.id AND c.kind = 'phone'
                   ORDER BY c.verified DESC, c.created_at LIMIT 1) AS phone,
                  (SELECT address FROM contact_points c WHERE c.party_id = p.id AND c.kind = 'email'
                   ORDER BY c.verified DESC, c.created_at LIMIT 1) AS email
                FROM parties p WHERE p.portfolio_id = $1 AND p.external_ref = $2
                """,
                portfolio,
                vendor_ref,
            )
        if row is not None and (row["phone"] or row["email"]):
            return PartyRef(
                "vendor",
                row["display_name"],
                str(row["id"]),
                vendor_ref,
                row["phone"],
                row["email"],
            )
        if self._pms is None:
            name = row["display_name"] if row is not None else vendor_ref
            return PartyRef("vendor", name, str(row["id"]) if row else None, vendor_ref)
        try:
            record = await self._pms.get_vendor(ExternalRef.parse(vendor_ref))
        except ProviderError as exc:
            raise _provider_failure(exc) from exc
        return PartyRef(
            "vendor",
            record.display_name,
            str(row["id"]) if row is not None else None,
            vendor_ref,
            record.phones[0] if record.phones else None,
            record.emails[0] if record.emails else None,
        )

    @activity.defn(name=ACTIVITY_EXPIRE_OFFER)
    async def expire_offer(self, close: OfferClose) -> None:
        """Move an open offer to ``accepted``/``declined``/``expired``/``withdrawn``. Only an
        open offer changes, so re-execution and late duplicates are no-ops."""
        if close.status not in ("accepted", "declined", "expired", "withdrawn"):
            raise ApplicationError(
                f"invalid offer status {close.status!r}", type="InvalidInput", non_retryable=True
            )
        async with self._db.transaction() as conn:
            await conn.execute(
                """
                UPDATE vendor_offers SET status = $2, responded_at = $3, response = $4
                WHERE id = $1 AND status = 'open'
                """,
                uuid.UUID(close.offer_id),
                close.status,
                close.at,
                close.response,
            )

    # ---- property-management system ------------------------------------------------------------

    @activity.defn(name=ACTIVITY_PMS_CREATE_SERVICE_REQUEST)
    async def pms_create_service_request(self, req: PmsServiceRequest) -> PmsResult:
        pms = self._pms
        if pms is None:
            return PmsResult(configured=False)
        key = derive_key(_PMS_SCOPE, req.workflow_id, req.step)
        draft = ServiceRequestDraft(
            unit_ref=ExternalRef.parse(req.unit_ref),
            property_ref=ExternalRef.parse(req.property_ref),
            tenant_ref=ExternalRef.parse(req.tenant_ref) if req.tenant_ref else None,
            title=req.title,
            description=req.description,
            category=IssueCategory(req.category),
            severity=Severity(req.severity),
            permission_to_enter=req.permission_to_enter,
            idempotency_marker=key,
        )

        async def create() -> str:
            return str(await pms.create_service_request(draft))

        return PmsResult(True, await self._guarded(key, req, create))

    @activity.defn(name=ACTIVITY_PMS_CREATE_WORK_ORDER)
    async def pms_create_work_order(self, req: PmsWorkOrder) -> PmsResult:
        pms = self._pms
        if pms is None:
            return PmsResult(configured=False)
        key = derive_key(_PMS_SCOPE, req.workflow_id, req.step)
        draft = WorkOrderDraft(
            service_request_ref=ExternalRef.parse(req.service_request_ref),
            vendor_ref=ExternalRef.parse(req.vendor_ref),
            title=req.title,
            description=req.description,
            scheduled_start=req.scheduled_start,
            not_to_exceed_cents=req.not_to_exceed_cents,
            idempotency_marker=key,
        )

        async def create() -> str:
            return str(await pms.create_work_order(draft))

        return PmsResult(True, await self._guarded(key, req, create))

    @activity.defn(name=ACTIVITY_PMS_UPDATE)
    async def pms_update(self, req: PmsUpdate) -> PmsResult:
        pms = self._pms
        if pms is None:
            return PmsResult(configured=False)
        key = derive_key(_PMS_SCOPE, req.workflow_id, req.step, req.target, req.ref)
        ref = ExternalRef.parse(req.ref)
        update = WorkUpdate(
            status=WorkStatus(req.status) if req.status else None,
            note=req.note,
            scheduled_start=req.scheduled_start,
            vendor_ref=ExternalRef.parse(req.vendor_ref) if req.vendor_ref else None,
        )

        async def apply() -> str:
            if req.target == "work_order":
                await pms.update_work_order(ref, update)
            elif req.target == "service_request":
                await pms.update_service_request(ref, update)
            else:
                raise ApplicationError(
                    f"unknown PMS target {req.target!r}", type="InvalidInput", non_retryable=True
                )
            return req.ref

        return PmsResult(True, await self._guarded(key, req, apply))

    async def _guarded(self, key: str, req: Any, effect: Callable[[], Awaitable[str]]) -> str:
        """Run a PMS side effect at most once per key (begin -> effect -> complete). After a
        takeover (previous holder crashed) the effect runs again; creates are reconciled by
        the adapter's marker search, updates are idempotent by content."""
        digest = request_hash(dataclasses.asdict(req))
        async with self._db.transaction() as conn:
            began = await idempotency.begin(conn, _PMS_SCOPE, key, digest, lock_for=_PMS_LOCK)
        if began.state is idempotency.BeginState.COMPLETED:
            response = began.response
            if isinstance(response, dict) and isinstance(response.get("ref"), str):
                return str(response["ref"])
            raise ApplicationError(
                f"stored PMS result for {key} is malformed", type="InvalidInput", non_retryable=True
            )
        if began.state is idempotency.BeginState.BUSY:
            raise ApplicationError(
                f"PMS operation {key} is in progress elsewhere", type="IdempotencyBusy"
            )
        try:
            ref = await effect()
        except ProviderError as exc:
            raise _provider_failure(exc) from exc
        async with self._db.transaction() as conn:
            await idempotency.complete(conn, _PMS_SCOPE, key, {"ref": ref})
        return ref

    # ---- classification ------------------------------------------------------------------------

    @activity.defn(name=ACTIVITY_CLASSIFY_ISSUE)
    async def classify_issue(self, inp: ClassifyInput) -> ClassifyResult | None:
        """LLM second opinion. Any configuration or provider failure yields ``None``: triage
        then stands on deterministic rules, and the workflow records why."""
        if self._classifier is None:
            return None
        valid = {c.value for c in IssueCategory}
        hint = IssueCategory(inp.category_hint) if inp.category_hint in valid else None
        try:
            result = await self._classifier.classify(inp.description, category_hint=hint)
        except (CapabilityUnavailable, ProviderError, RelayError, TimeoutError) as exc:
            activity.logger.warning("issue classifier unavailable: %s", exc)
            return None
        return ClassifyResult(
            result.category.value, result.severity.value, result.rationale, result.model
        )


# --- SQL helpers ---------------------------------------------------------------------------------


async def _upsert_projection(
    conn: Connection, p: Projection, extra_flags: Sequence[str] = ()
) -> None:
    flags = sorted({*p.flags, *extra_flags})
    await conn.execute(
        """
        INSERT INTO maintenance_requests (
            id, portfolio_id, workflow_id, conversation_id, tenant_party_id, unit_ref,
            property_ref, category, severity, stage, title, description, policy_version,
            duplicate_of, assigned_vendor_ref, scheduled_start, scheduled_end,
            pms_service_request_ref, pms_work_order_ref, flags, created_at, updated_at, closed_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18,
                $19, $20, $21, $22, $23)
        ON CONFLICT (id) DO UPDATE SET
            category = EXCLUDED.category,
            severity = EXCLUDED.severity,
            stage = EXCLUDED.stage,
            title = EXCLUDED.title,
            duplicate_of = EXCLUDED.duplicate_of,
            assigned_vendor_ref = EXCLUDED.assigned_vendor_ref,
            scheduled_start = EXCLUDED.scheduled_start,
            scheduled_end = EXCLUDED.scheduled_end,
            pms_service_request_ref = EXCLUDED.pms_service_request_ref,
            pms_work_order_ref = EXCLUDED.pms_work_order_ref,
            flags = ARRAY(SELECT DISTINCT unnest(maintenance_requests.flags || EXCLUDED.flags)
                          ORDER BY 1),
            updated_at = EXCLUDED.updated_at,
            closed_at = EXCLUDED.closed_at
        WHERE maintenance_requests.updated_at <= EXCLUDED.updated_at
        """,
        uuid.UUID(p.request_id),
        uuid.UUID(p.portfolio_id),
        p.workflow_id,
        uuid.UUID(p.conversation_id) if p.conversation_id else None,
        uuid.UUID(p.tenant_party_id) if p.tenant_party_id else None,
        p.unit_ref,
        p.property_ref,
        p.category,
        p.severity,
        p.stage,
        p.title,
        p.description,
        p.policy_version,
        uuid.UUID(p.duplicate_of) if p.duplicate_of else None,
        p.vendor_ref,
        p.scheduled_start,
        p.scheduled_end,
        p.pms_service_request_ref,
        p.pms_work_order_ref,
        flags,
        p.reported_at,
        p.as_of,
        p.closed_at,
    )


async def _ensure_party(
    conn: Connection, portfolio: uuid.UUID, party: PartyRef
) -> uuid.UUID | None:
    """The ``parties`` row for a prompt's addressee. Known parties are referenced by id;
    parties known only by PMS reference are cached (with their contact points) so the inbox
    router can resolve their replies."""
    if party.party_id:
        return uuid.UUID(party.party_id)
    if not party.external_ref:
        return None
    await conn.execute(
        """
        INSERT INTO parties (id, portfolio_id, kind, display_name, external_ref)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (portfolio_id, external_ref) DO NOTHING
        """,
        derived_uuid(derive_key("party", str(portfolio), party.external_ref)),
        portfolio,
        party.kind,
        party.display_name or party.external_ref,
        party.external_ref,
    )
    party_id: uuid.UUID = await conn.fetchval(
        "SELECT id FROM parties WHERE portfolio_id = $1 AND external_ref = $2",
        portfolio,
        party.external_ref,
    )
    for kind, address in (("phone", party.phone), ("email", party.email)):
        if address:
            await conn.execute(
                """
                INSERT INTO contact_points (portfolio_id, kind, address, party_id, source)
                VALUES ($1, $2, $3, $4, 'pms')
                ON CONFLICT DO NOTHING
                """,
                portfolio,
                kind,
                address.lower() if kind == "email" else address,
                party_id,
            )
    return party_id


async def _free_code(conn: Connection, spec: OfferSpec) -> str:
    """A code not used by another open offer to the same vendor, so a bare ``YES 4821`` from
    that vendor is unambiguous. Deterministic for a given database state."""
    code = ""
    for salt in range(_CODE_ATTEMPTS):
        code = offer_code(spec.request_id, spec.vendor_ref, spec.round, salt)
        taken = await conn.fetchval(
            "SELECT 1 FROM vendor_offers WHERE vendor_ref = $1 AND code = $2 AND status = 'open'",
            spec.vendor_ref,
            code,
        )
        if taken is None:
            return code
    return code


def _outbox_message(batch: MessageBatch, m: OutboundMessage, not_before: Any) -> NewOutboxMessage:
    key = derive_key(m.kind, batch.workflow_id, m.step, m.recipient, m.attempt)
    channel = OutboxChannel(m.channel)
    payload: SmsPayload | EmailPayload | PagePayload
    if channel is OutboxChannel.SMS:
        payload = SmsPayload(to=m.recipient, body=m.body)
    elif channel is OutboxChannel.EMAIL:
        payload = EmailPayload(
            to=m.recipient, subject=m.subject or "Maintenance request", text=m.body
        )
    else:
        payload = PagePayload(
            dedup_key=m.page_dedup_key or key,
            severity=Severity(m.page_severity or Severity.EMERGENCY.value),
            summary=m.body[:1024],
            contact=m.page_contact or m.recipient,
            request_id=batch.request_id,
            details={EVENT_ACTION_DETAIL: m.page_action} if m.page_action else {},
        )
    return NewOutboxMessage(
        portfolio_id=uuid.UUID(batch.portfolio_id),
        idempotency_key=key,
        channel=channel,
        recipient=m.recipient,
        payload=payload,
        conversation_id=uuid.UUID(batch.conversation_id) if batch.conversation_id else None,
        request_id=uuid.UUID(batch.request_id),
        urgent=m.urgent,
        not_before=not_before,
    )
