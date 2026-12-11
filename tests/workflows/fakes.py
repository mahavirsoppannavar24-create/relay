"""Test doubles for the maintenance workflow: recording fake activities (registered under the
real activity names) and a fake property-management system. Test code only."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from temporalio import activity
from temporalio.client import WorkflowHandle
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment

from relay.domain.errors import CapabilityUnavailable
from relay.domain.refs import ExternalRef
from relay.integrations.pms.protocol import (
    LeaseRecord,
    OpenWorkItem,
    PropertyRecord,
    ServiceRequestDraft,
    TenantRecord,
    UnitRecord,
    VendorRecord,
    WorkOrderDraft,
    WorkUpdate,
)
from relay.policy.loader import load_policy_file, policy_document
from relay.policy.model import Policy
from relay.workflows.contracts import (
    ActorRef,
    CompletionReport,
    ContactRoute,
    ContractorResponse,
    IssueReport,
    MaintenanceRequestInput,
    RequestSnapshot,
    SafetyPrecheck,
    SlotSelection,
    VerificationResponse,
    workflow_id_for,
)
from relay.workflows.maintenance import models as m
from relay.workflows.maintenance.activities import offer_code
from relay.workflows.maintenance.gateway import TemporalWorkflowGateway
from relay.workflows.maintenance.worker import build_worker
from tests.testkit.temporal import time_skipping_env

EXAMPLE_POLICY = Path(__file__).resolve().parents[2] / "examples/policy/portfolio.example.yaml"
PORTFOLIO_ID = "0190a000-0000-7000-8000-000000000001"
TENANT_PHONE = "+15555550142"
DEFAULT_REPORTED_AT = datetime(2026, 12, 1, 15, 0, tzinfo=UTC)
"""Placeholder report time. ``Harness.start`` replaces it with the test server's current time
so SLA clocks (which run from the report) start with the workflow; pass ``reported_at`` to
``make_input`` explicitly to start a request with part of its SLA already used."""


def example_policy(**updates: Any) -> Policy:
    """The shipped example policy, with top-level sections replaced via ``updates``."""
    policy = load_policy_file(EXAMPLE_POLICY)
    return policy.model_copy(update=updates) if updates else policy


def make_input(
    description: str,
    *,
    hint: str | None = "plumbing",
    request_id: str | None = None,
    precheck: SafetyPrecheck | None = None,
    carried_state: dict[str, Any] | None = None,
    unit_ref: str = "pms:unit:501",
    property_ref: str = "pms:property:200",
    reported_at: datetime | None = None,
) -> MaintenanceRequestInput:
    return MaintenanceRequestInput(
        request_id=request_id or str(uuid.uuid4()),
        portfolio_id=PORTFOLIO_ID,
        policy_version=1,
        tenant_name="Test Tenant",
        contact=ContactRoute(phone=TENANT_PHONE),
        unit_ref=unit_ref,
        property_ref=property_ref,
        unit_label="Unit 5B",
        property_label="Example Court",
        issue=IssueReport(
            description=description,
            reported_via="sms",
            reported_at=reported_at or DEFAULT_REPORTED_AT,
            category_hint=hint,
            access_notes="Dog in the back room",
        ),
        tenant_ref="pms:tenant:9001",
        safety_precheck=precheck,
        carried_state=carried_state,
    )


def vendor_party(vendor_ref: str) -> m.PartyRef:
    num = vendor_ref.rsplit(":", 1)[-1]
    return m.PartyRef("vendor", f"Vendor {num}", None, vendor_ref, f"+1555555{num[-4:]}", None)


class RecordingActivities:
    """Fake activities that record every call and answer deterministically."""

    def __init__(
        self,
        policy: Policy,
        *,
        classification: m.ClassifyResult | None = None,
        classifier_error: bool = False,
        duplicate: m.DuplicateFound | None = None,
        pms_configured: bool = True,
    ) -> None:
        self.policy = policy
        self.classification = classification
        self.classifier_error = classifier_error
        self.duplicate = duplicate
        self.pms_configured = pms_configured
        self.calls: list[tuple[str, Any]] = []
        self.batches: list[m.MessageBatch] = []
        self.decisions: list[m.DecisionRecord] = []
        self.projections: list[m.Projection] = []
        self.offers: list[m.OfferSpec] = []
        self.offer_status: dict[str, str] = {}
        self.prompts: list[m.PromptSpec] = []
        self.withdrawals: list[m.WithdrawPrompts] = []
        self.pms: list[Any] = []
        self.held_decisions: dict[str, asyncio.Event] = {}
        """``record_decision`` for these command ids blocks until the event is set, which
        keeps the Update handler that awaits it in flight."""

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

    # -- queries used by tests --

    def messages(self, kind: str | None = None) -> list[tuple[datetime, m.OutboundMessage]]:
        return [
            (b.at, x) for b in self.batches for x in b.messages if kind is None or x.kind == kind
        ]

    def kinds(self) -> list[str]:
        return [x.kind for _, x in self.messages()]

    def offers_for(self, request_id: str) -> list[m.OfferSpec]:
        return [o for o in self.offers if o.request_id == request_id]

    @staticmethod
    def offer_id(spec: m.OfferSpec) -> str:
        return f"offer:{spec.request_id}:{spec.vendor_ref}:{spec.round}"

    # -- activities --

    @activity.defn(name=m.ACTIVITY_LOAD_POLICY)
    async def load_policy(self, inp: m.LoadPolicyInput) -> dict[str, Any]:
        self.calls.append((m.ACTIVITY_LOAD_POLICY, inp))
        return policy_document(self.policy)

    @activity.defn(name=m.ACTIVITY_PROJECT)
    async def project(self, p: m.Projection) -> None:
        self.projections.append(p)

    @activity.defn(name=m.ACTIVITY_RECORD_DECISION)
    async def record_decision(self, d: m.DecisionRecord) -> None:
        held = self.held_decisions.get(d.command_id)
        if held is not None:
            await held.wait()
        if all(x.command_id != d.command_id for x in self.decisions):
            self.decisions.append(d)

    @activity.defn(name=m.ACTIVITY_DETECT_DUPLICATE)
    async def detect_duplicate(self, check: m.DuplicateCheck) -> m.DuplicateFound | None:
        self.calls.append((m.ACTIVITY_DETECT_DUPLICATE, check))
        return self.duplicate

    @activity.defn(name=m.ACTIVITY_ENQUEUE_MESSAGES)
    async def enqueue_messages(self, batch: m.MessageBatch) -> int:
        self.batches.append(batch)
        return len(batch.messages)

    @activity.defn(name=m.ACTIVITY_ISSUE_PROMPT)
    async def issue_prompt(self, spec: m.PromptSpec) -> str | None:
        self.prompts.append(spec)
        return f"prompt:{spec.workflow_id}:{spec.step}:{spec.kind}"

    @activity.defn(name=m.ACTIVITY_WITHDRAW_PROMPTS)
    async def withdraw_prompts(self, w: m.WithdrawPrompts) -> int:
        self.withdrawals.append(w)
        return 1

    @activity.defn(name=m.ACTIVITY_CREATE_VENDOR_OFFER)
    async def create_vendor_offer(self, spec: m.OfferSpec) -> m.OfferCreated:
        self.offers.append(spec)
        oid = self.offer_id(spec)
        self.offer_status.setdefault(oid, "open")
        code = offer_code(spec.request_id, spec.vendor_ref, spec.round)
        return m.OfferCreated(oid, code, vendor_party(spec.vendor_ref), reachable=True)

    @activity.defn(name=m.ACTIVITY_EXPIRE_OFFER)
    async def expire_offer(self, close: m.OfferClose) -> None:
        if self.offer_status.get(close.offer_id) == "open":
            self.offer_status[close.offer_id] = close.status

    @activity.defn(name=m.ACTIVITY_PMS_CREATE_SERVICE_REQUEST)
    async def pms_create_service_request(self, req: m.PmsServiceRequest) -> m.PmsResult:
        self.pms.append(req)
        return m.PmsResult(True, "pms:task:1") if self.pms_configured else m.PmsResult(False)

    @activity.defn(name=m.ACTIVITY_PMS_CREATE_WORK_ORDER)
    async def pms_create_work_order(self, req: m.PmsWorkOrder) -> m.PmsResult:
        self.pms.append(req)
        return m.PmsResult(True, f"pms:workorder:{len(self.pms)}")

    @activity.defn(name=m.ACTIVITY_PMS_UPDATE)
    async def pms_update(self, req: m.PmsUpdate) -> m.PmsResult:
        self.pms.append(req)
        return m.PmsResult(True, req.ref)

    @activity.defn(name=m.ACTIVITY_CLASSIFY_ISSUE)
    async def classify_issue(self, inp: m.ClassifyInput) -> m.ClassifyResult | None:
        if self.classifier_error:
            raise ApplicationError(
                "model provider failed", type="ProviderError", non_retryable=True
            )
        return self.classification


class FakePMS:
    """In-memory property-management system honouring the idempotency-marker contract:
    a create whose marker already exists returns the existing record."""

    system = "pms"

    def __init__(self) -> None:
        self.created: dict[str, ExternalRef] = {}
        self.create_calls = 0
        self.updates: list[tuple[ExternalRef, WorkUpdate]] = []
        self.vendors: dict[str, VendorRecord] = {}

    def add_vendor(self, ref: str, phone: str) -> None:
        r = ExternalRef.parse(ref)
        self.vendors[ref] = VendorRecord(r, f"Vendor {r.id}", (phone,), (), ("plumbing",), True)

    async def find_tenants(
        self, *, phone: str | None = None, email: str | None = None
    ) -> Sequence[TenantRecord]:
        return []

    async def leases_for_tenant(self, tenant_ref: ExternalRef) -> Sequence[LeaseRecord]:
        return []

    async def get_unit(self, unit_ref: ExternalRef) -> UnitRecord:
        return UnitRecord(unit_ref, ExternalRef("pms", "property", "200"), "5B", None)

    async def get_property(self, property_ref: ExternalRef) -> PropertyRecord:
        return PropertyRecord(property_ref, "Example Court", None)

    async def get_vendor(self, vendor_ref: ExternalRef) -> VendorRecord:
        return self.vendors[str(vendor_ref)]

    async def list_vendors(self) -> Sequence[VendorRecord]:
        return list(self.vendors.values())

    async def open_work_for_unit(self, unit_ref: ExternalRef) -> Sequence[OpenWorkItem]:
        return []

    async def _create(self, marker: str, kind: str) -> ExternalRef:
        self.create_calls += 1
        if marker not in self.created:
            self.created[marker] = ExternalRef("pms", kind, str(len(self.created) + 1))
        return self.created[marker]

    async def create_service_request(self, draft: ServiceRequestDraft) -> ExternalRef:
        return await self._create(draft.idempotency_marker, "task")

    async def create_work_order(self, draft: WorkOrderDraft) -> ExternalRef:
        return await self._create(draft.idempotency_marker, "workorder")

    async def update_service_request(self, ref: ExternalRef, update: WorkUpdate) -> None:
        self.updates.append((ref, update))

    async def update_work_order(self, ref: ExternalRef, update: WorkUpdate) -> None:
        self.updates.append((ref, update))


# --- harness ---------------------------------------------------------------------------------

OPERATOR = ActorRef("operator", "op-1", "Olivia Operator", ["operator"])
APPROVER = ActorRef("operator", "ap-1", "Avery Approver", ["approver"])
ON_CALL = ActorRef("on_call", "oc-1", "Casey OnCall", ["on_call"])
VENDOR_ACTOR = ActorRef("vendor", "pms:vendor:2001", "Vendor 2001")


@dataclass
class Harness:
    env: WorkflowEnvironment
    fakes: RecordingActivities
    gateway: TemporalWorkflowGateway
    task_queue: str
    handles: dict[str, WorkflowHandle[Any, Any]] = field(default_factory=dict)
    answered: set[str] = field(default_factory=set)

    async def start(self, inp: MaintenanceRequestInput) -> str:
        if inp.issue.reported_at == DEFAULT_REPORTED_AT:
            issue = replace(inp.issue, reported_at=await self.now())
            inp = replace(inp, issue=issue)
        outcome = await self.gateway.report_issue(inp)
        assert outcome.started
        self.handles[inp.request_id] = self.env.client.get_workflow_handle(
            workflow_id_for(inp.request_id)
        )
        return inp.request_id

    async def snap(self, rid: str) -> RequestSnapshot:
        return await self.gateway.snapshot(rid)

    async def until(
        self, rid: str, pred: Callable[[RequestSnapshot], bool], what: str, timeout_s: float = 20
    ) -> RequestSnapshot:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_s
        while True:
            try:
                snap = await self.snap(rid)
            except CapabilityUnavailable:
                # The time-skipping test server intermittently never answers a query that
                # races a continue-as-new (the RPC times out); polling again recovers.
                if loop.time() > deadline:
                    raise
                await asyncio.sleep(0.1)
                continue
            if pred(snap):
                return snap
            if loop.time() > deadline:
                raise AssertionError(
                    f"timed out waiting for {what}; stage={snap.stage} pending={snap.pending}"
                )
            await asyncio.sleep(0.05)

    async def stage(self, rid: str, stage: str, timeout_s: float = 20) -> RequestSnapshot:
        return await self.until(rid, lambda s: s.stage == stage, f"stage {stage}", timeout_s)

    async def pending(self, rid: str, kind: str) -> RequestSnapshot:
        return await self.until(
            rid, lambda s: any(p.kind == kind for p in s.pending), f"pending {kind}"
        )

    async def now(self) -> datetime:
        return await self.env.get_current_time()

    async def skip(self, delta: timedelta) -> None:
        await self.env.sleep(delta)

    async def skip_until(self, at: datetime) -> None:
        delta = at - await self.now()
        if delta > timedelta(0):
            await self.env.sleep(delta + timedelta(seconds=2))

    def current_offer(self, rid: str) -> m.OfferSpec:
        return self.fakes.offers_for(rid)[-1]

    async def fresh_offer(self, rid: str) -> m.OfferSpec:
        """The newest offer that has not been answered yet (waits for it to be sent)."""

        def ready(s: RequestSnapshot) -> bool:
            offers = self.fakes.offers_for(rid)
            return (
                bool(offers)
                and RecordingActivities.offer_id(offers[-1]) not in self.answered
                and any(p.kind == "vendor_response" for p in s.pending)
            )

        await self.until(rid, ready, "a new vendor offer")
        return self.current_offer(rid)

    async def respond(
        self,
        rid: str,
        *,
        accept: bool = True,
        windows: list[int] | None = None,
        quote: int | None = None,
    ) -> None:
        spec = await self.fresh_offer(rid)
        self.answered.add(RecordingActivities.offer_id(spec))
        prompt = [p for p in self.fakes.prompts if p.kind == "vendor_offer"][-1]
        chosen = [prompt.options[i] for i in (windows if windows is not None else [0])]
        await self.gateway.contractor_response(
            rid,
            ContractorResponse(
                response_id=str(uuid.uuid4()),
                offer_id=RecordingActivities.offer_id(spec),
                vendor_ref=spec.vendor_ref,
                accepted=accept,
                received_at=await self.now(),
                proposed_windows=chosen if accept else [],
                quote_cents=quote,
            ),
        )

    async def select_slot(self, rid: str, index: int = 0) -> None:
        await self.pending(rid, "tenant_slot")
        prompt = [p for p in self.fakes.prompts if p.kind == "slot_selection"][-1]
        pid = f"prompt:{prompt.workflow_id}:{prompt.step}:{prompt.kind}"
        await self.gateway.slot_selected(
            rid, SlotSelection(str(uuid.uuid4()), pid, index, await self.now())
        )

    async def complete(self, rid: str) -> None:
        await self.stage(rid, "scheduled")
        await self.gateway.completion_reported(
            rid, CompletionReport(str(uuid.uuid4()), VENDOR_ACTOR, await self.now(), "fixed")
        )

    async def verify(self, rid: str, resolved: bool) -> None:
        await self.pending(rid, "verification")
        await self.gateway.verification_response(
            rid, VerificationResponse(str(uuid.uuid4()), resolved, await self.now())
        )

    async def drive_to_scheduled(self, rid: str) -> None:
        await self.respond(rid)
        await self.select_slot(rid)
        await self.stage(rid, "scheduled")

    async def result(self, rid: str) -> str:
        result: str = await self.handles[rid].result()
        return result


@asynccontextmanager
async def harness(policy: Policy | None = None, **fake_options: Any) -> AsyncIterator[Harness]:
    fakes = RecordingActivities(policy or example_policy(), **fake_options)
    task_queue = f"relay-test-{uuid.uuid4().hex[:8]}"
    async with (
        time_skipping_env() as env,
        build_worker(env.client, fakes.all(), task_queue=task_queue),
    ):
        gateway = TemporalWorkflowGateway(
            env.client, task_queue=task_queue, rpc_timeout=timedelta(seconds=2)
        )
        yield Harness(env, fakes, gateway, task_queue)
