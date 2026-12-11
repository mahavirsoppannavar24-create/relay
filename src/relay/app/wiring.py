"""Builds every component of both processes from ``Settings``.

Rules this module enforces:

* A capability whose configuration is missing is reported by ``evaluate_capabilities`` and
  its component is replaced by an explicit *unavailable* object that raises
  ``CapabilityUnavailable`` naming the missing settings (``UnavailableWorkflowGateway``,
  ``UnavailableDialogueModel``). Nothing is ever replaced by a simulation; callers already
  handle ``CapabilityUnavailable`` (holding replies, direct pages, TwiML rejection).
* The database is the one hard requirement: neither process can do anything useful
  without its system of record, so a missing ``RELAY_DATABASE__URL`` fails startup.
* The Temporal client is created *lazily*: the API must keep taking calls and messages
  while Temporal is unreachable (safety escalation pages directly then); the gateway maps the
  connection failure to ``CapabilityUnavailable`` per request and ``/readyz`` reports it.

``Overrides`` exists for tests, which substitute scripted providers and recording
deliverers at the provider seams; production code never sets it.
"""

from __future__ import annotations

import contextlib
import logging
import os
import socket
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from datetime import timedelta
from typing import NoReturn

import httpx
from temporalio.client import Client

from relay.agent.classifier import LLMIssueClassifier
from relay.agent.prompts import PromptBuilder
from relay.agent.readmodel import PgAgentReadModel
from relay.agent.responder import AgentTextResponder
from relay.agent.summarizer import Summarizer
from relay.agent.tools import AgentToolExecutor, ToolDependencies
from relay.config.capabilities import CapabilityStatus, evaluate_capabilities
from relay.config.settings import Settings, TemporalSettings
from relay.conversations.context import PgContextAssembler
from relay.conversations.escalation import SafetyEscalator
from relay.conversations.identity import PgIdentityResolver
from relay.conversations.policy_cache import ActivePolicyCache
from relay.conversations.router import InboxSettings, PgInboundRouter
from relay.conversations.store import PgConversationStore
from relay.conversations.voice_host import VoiceCallHost, VoiceProviders
from relay.dialogue.anthropic import AnthropicDialogueModel
from relay.dialogue.protocols import DialogueModel
from relay.dialogue.types import DialogueEvent, DialogueRequest
from relay.domain.clock import Clock, SystemClock
from relay.domain.enums import OutboxChannel
from relay.domain.errors import CapabilityUnavailable, ConfigurationError
from relay.integrations.delivery.dispatcher import DispatcherConfig, OutboxDispatcher
from relay.integrations.delivery.paging import build_pager
from relay.integrations.delivery.protocol import Deliverer
from relay.integrations.delivery.sendgrid import SendGridDeliverer
from relay.integrations.delivery.twilio_sms import TwilioSmsDeliverer
from relay.integrations.pms.buildium import BuildiumPMS
from relay.integrations.pms.protocol import PropertyManagementSystem
from relay.realtime.contracts import VoiceSessionConfig, VoiceSessionRunner
from relay.realtime.protocols import SpeechRecognizer, SpeechSynthesizer
from relay.realtime.session.runner import VoiceSession
from relay.realtime.speech.factory import build_recognizer, build_synthesizer
from relay.storage.db import Database, DatabaseOptions
from relay.workflows.contracts import (
    ApprovalDecision,
    AssignVendorCommand,
    CancelCommand,
    CommandResult,
    CompletionReport,
    ContractorResponse,
    EmergencyAck,
    IssueClassifier,
    MaintenanceRequestInput,
    ReportOutcome,
    RequestSnapshot,
    RescheduleCommand,
    SlotSelection,
    TenantMessage,
    VerificationResponse,
    WorkflowGateway,
)
from relay.workflows.maintenance.gateway import TemporalWorkflowGateway

log = logging.getLogger(__name__)

IDENTITY_REFRESH = timedelta(hours=12)
"""How old cached PMS identity may get before resolution re-queries the PMS."""


# --- explicit unavailability ------------------------------------------------------------------


def _missing(status: CapabilityStatus) -> str:
    return "missing " + ", ".join(status.missing) if status.missing else "not configured"


class UnavailableWorkflowGateway:
    """``WorkflowGateway`` used when no Temporal address is configured."""

    def __init__(self, reason: str) -> None:
        self._reason = reason

    def _fail(self) -> NoReturn:
        raise CapabilityUnavailable("workflows", self._reason)

    async def report_issue(self, request: MaintenanceRequestInput) -> ReportOutcome:
        self._fail()

    async def tenant_message(self, request_id: str, message: TenantMessage) -> None:
        self._fail()

    async def contractor_response(self, request_id: str, response: ContractorResponse) -> None:
        self._fail()

    async def slot_selected(self, request_id: str, selection: SlotSelection) -> None:
        self._fail()

    async def completion_reported(self, request_id: str, report: CompletionReport) -> None:
        self._fail()

    async def verification_response(self, request_id: str, response: VerificationResponse) -> None:
        self._fail()

    async def decide_approval(self, request_id: str, decision: ApprovalDecision) -> CommandResult:
        self._fail()

    async def acknowledge_emergency(self, request_id: str, ack: EmergencyAck) -> CommandResult:
        self._fail()

    async def cancel(self, request_id: str, command: CancelCommand) -> CommandResult:
        self._fail()

    async def reschedule(self, request_id: str, command: RescheduleCommand) -> CommandResult:
        self._fail()

    async def assign_vendor(self, request_id: str, command: AssignVendorCommand) -> CommandResult:
        self._fail()

    async def snapshot(self, request_id: str) -> RequestSnapshot:
        self._fail()


class UnavailableDialogueModel:
    """``DialogueModel`` used when no model provider is configured. Opening a stream raises
    ``CapabilityUnavailable``; the text responder answers with its holding reply and hands
    the thread to staff, triage proceeds on deterministic rules."""

    def __init__(self, reason: str) -> None:
        self._reason = reason

    @property
    def name(self) -> str:
        return "unavailable"

    def stream(
        self, request: DialogueRequest
    ) -> AbstractAsyncContextManager[AsyncIterator[DialogueEvent]]:
        return _Refused(CapabilityUnavailable("dialogue", self._reason))


class _Refused(AbstractAsyncContextManager[AsyncIterator[DialogueEvent]]):
    def __init__(self, error: Exception) -> None:
        self._error = error

    async def __aenter__(self) -> AsyncIterator[DialogueEvent]:
        raise self._error

    async def __aexit__(self, *exc: object) -> None:
        return None


# --- test seams -------------------------------------------------------------------------------


@dataclass
class Overrides:
    """Provider substitutions for tests. Unset fields come from configuration."""

    temporal_client: Client | None = None
    gateway: WorkflowGateway | None = None
    dialogue_model: DialogueModel | None = None
    recognizer: Callable[[], SpeechRecognizer] | None = None
    synthesizer: Callable[[], SpeechSynthesizer] | None = None
    pms: PropertyManagementSystem | None = None
    deliverers: Mapping[OutboxChannel, Deliverer] | None = None
    clock: Clock | None = None
    voice_runner: VoiceSessionRunner | None = None
    session_config: VoiceSessionConfig | None = None
    inbox: InboxSettings | None = None
    dispatcher: DispatcherConfig | None = None
    carrier_http: httpx.AsyncClient | None = None
    """HTTP client for carrier REST calls made by the voice routes (call hangups)."""


# --- runtime ----------------------------------------------------------------------------------


def worker_identity(role: str) -> str:
    return f"{role}@{socket.gethostname()}:{os.getpid()}"


async def connect_temporal(settings: TemporalSettings, *, lazy: bool) -> Client:
    if not settings.address:
        raise CapabilityUnavailable("workflows", "missing RELAY_TEMPORAL__ADDRESS")
    # An exported but empty RELAY_TEMPORAL__API_KEY means no key (and does not force TLS).
    api_key = (settings.api_key.get_secret_value() if settings.api_key is not None else "") or None
    # Temporal Cloud API-key authentication is only accepted over TLS.
    return await Client.connect(
        settings.address,
        namespace=settings.namespace,
        api_key=api_key,
        tls=settings.tls or api_key is not None,
        lazy=lazy,
    )


@dataclass
class Runtime:
    """Components shared by the API and worker processes."""

    settings: Settings
    capabilities: Mapping[str, CapabilityStatus]
    clock: Clock
    db: Database
    temporal: Client | None
    gateway: WorkflowGateway
    model: DialogueModel
    dialogue_available: bool
    pms: PropertyManagementSystem | None
    store: PgConversationStore
    identity: PgIdentityResolver
    assembler: PgContextAssembler
    policies: ActivePolicyCache
    escalator: SafetyEscalator
    read_model: PgAgentReadModel
    tools: AgentToolExecutor
    responder: AgentTextResponder
    router: PgInboundRouter
    classifier: IssueClassifier | None
    overrides: Overrides
    closers: list[Callable[[], Awaitable[None]]] = field(default_factory=list)

    async def aclose(self) -> None:
        for close in reversed(self.closers):
            try:
                await close()
            except Exception:
                log.exception("closing a component failed")
        self.closers.clear()


def database_options(settings: Settings, role: str) -> DatabaseOptions:
    d = settings.database
    return DatabaseOptions(
        min_size=d.min_pool,
        max_size=d.max_pool,
        statement_timeout_ms=d.statement_timeout_ms,
        application_name=f"relay-{role}",
    )


async def build_runtime(
    settings: Settings, *, role: str, overrides: Overrides | None = None
) -> Runtime:
    ov = overrides or Overrides()
    caps = evaluate_capabilities(settings)
    if settings.database.url is None:
        raise ConfigurationError("database", ["RELAY_DATABASE__URL is not set"])
    clock = ov.clock or SystemClock()
    db = await Database.connect(
        settings.database.url.get_secret_value(), database_options(settings, role)
    )
    closers: list[Callable[[], Awaitable[None]]] = [db.close]
    try:
        temporal = ov.temporal_client
        if temporal is None and caps["workflows"].available:
            temporal = await connect_temporal(settings.temporal, lazy=True)
        gateway: WorkflowGateway
        if ov.gateway is not None:
            gateway = ov.gateway
        elif temporal is not None:
            gateway = TemporalWorkflowGateway(temporal, task_queue=settings.temporal.task_queue)
        else:
            gateway = UnavailableWorkflowGateway(_missing(caps["workflows"]))

        model: DialogueModel
        dialogue_available = ov.dialogue_model is not None or caps["dialogue"].available
        if ov.dialogue_model is not None:
            model = ov.dialogue_model
        elif caps["dialogue"].available:
            anthropic_model = AnthropicDialogueModel(settings.anthropic)
            closers.append(anthropic_model.aclose)
            model = anthropic_model
        else:
            model = UnavailableDialogueModel(_missing(caps["dialogue"]))

        pms: PropertyManagementSystem | None = ov.pms
        if pms is None and caps["pms.buildium"].available:
            buildium = BuildiumPMS.from_settings(settings.buildium)
            closers.append(buildium.aclose)
            pms = buildium

        store = PgConversationStore(db, clock=clock)
        identity = PgIdentityResolver(db, pms, IDENTITY_REFRESH, clock=clock)
        summarizer = Summarizer(model)
        assembler = PgContextAssembler(db, store, summarizer.summarize, clock=clock)
        policies = ActivePolicyCache(db)
        # Without a workflow service the escalator pages on-call directly (its documented
        # fallback) instead of attempting a report that cannot succeed.
        escalator = SafetyEscalator(
            store, gateway if temporal is not None or ov.gateway is not None else None
        )
        read_model = PgAgentReadModel(db)
        tools = AgentToolExecutor(
            ToolDependencies(
                database=db,
                gateway=gateway,
                identity=identity,
                conversations=store,
                policy=policies.get_active,
                requests=read_model,
                prompts=read_model,
                clock=clock,
            )
        )
        responder = AgentTextResponder(
            model=model,
            tools=tools,
            store=store,
            database=db,
            policy=policies.get_active,
            prompts=PromptBuilder(),
            clock=clock,
        )
        router = PgInboundRouter(
            db, store, identity, assembler, responder, gateway, escalator, policies, clock=clock
        )
        classifier = LLMIssueClassifier(model) if dialogue_available else None
    except BaseException:
        for close in reversed(closers):
            with contextlib.suppress(Exception):
                await close()
        raise
    return Runtime(
        settings=settings,
        capabilities=caps,
        clock=clock,
        db=db,
        temporal=temporal,
        gateway=gateway,
        model=model,
        dialogue_available=dialogue_available,
        pms=pms,
        store=store,
        identity=identity,
        assembler=assembler,
        policies=policies,
        escalator=escalator,
        read_model=read_model,
        tools=tools,
        responder=responder,
        router=router,
        classifier=classifier,
        overrides=ov,
        closers=closers,
    )


# --- API-only components ---------------------------------------------------------------------


def build_call_host(rt: Runtime) -> VoiceCallHost:
    settings = rt.settings
    ov = rt.overrides
    voice = rt.capabilities["voice"]
    recognizer = ov.recognizer or (lambda: build_recognizer(settings))
    synthesizer = ov.synthesizer or (lambda: build_synthesizer(settings))
    tools = rt.tools
    return VoiceCallHost(
        rt.db,
        rt.store,
        rt.identity,
        rt.assembler,
        PromptBuilder(),
        rt.policies,
        rt.escalator,
        ov.voice_runner or VoiceSession(),
        VoiceProviders(
            recognizer=recognizer,
            synthesizer=synthesizer,
            model=rt.model,
            # Bound to the call: voice turn ids restart at every call, so the call session id
            # is what keeps a later call's turn from reusing an earlier call's effect keys.
            tools=lambda scope: tools.for_call(scope.call_session_id),
        ),
        settings=settings.voice,
        capability=lambda: voice,
        session_config=ov.session_config,
        clock=rt.clock,
    )


# --- worker-only components ------------------------------------------------------------------


@dataclass
class Delivery:
    deliverers: dict[OutboxChannel, Deliverer]
    unavailable: dict[str, str]
    closers: list[Callable[[], Awaitable[None]]]


def build_deliverers(settings: Settings, overrides: Overrides | None = None) -> Delivery:
    if overrides is not None and overrides.deliverers is not None:
        return Delivery(dict(overrides.deliverers), {}, [])
    caps = evaluate_capabilities(settings)
    out: dict[OutboxChannel, Deliverer] = {}
    unavailable: dict[str, str] = {}
    closers: list[Callable[[], Awaitable[None]]] = []
    if caps["messaging.sms"].available:
        sms = TwilioSmsDeliverer.from_settings(settings.twilio)
        out[OutboxChannel.SMS] = sms
        closers.append(sms.aclose)
    else:
        unavailable["messaging.sms"] = _missing(caps["messaging.sms"])
    if caps["messaging.email"].available:
        email = SendGridDeliverer.from_settings(settings.sendgrid)
        out[OutboxChannel.EMAIL] = email
        closers.append(email.aclose)
    else:
        unavailable["messaging.email"] = _missing(caps["messaging.email"])
    if caps["paging"].available:
        pager = build_pager(settings.paging)
        out[OutboxChannel.PAGE] = pager
        aclose = getattr(pager, "aclose", None)
        if aclose is not None:
            closers.append(aclose)
    else:
        unavailable["paging"] = _missing(caps["paging"])
    return Delivery(out, unavailable, closers)


def build_dispatcher(rt: Runtime, delivery: Delivery) -> OutboxDispatcher | None:
    if not delivery.deliverers:
        return None
    return OutboxDispatcher(
        rt.db,
        delivery.deliverers,
        worker_id=worker_identity("outbox"),
        config=rt.overrides.dispatcher,
        clock=rt.clock,
        public_base_url=rt.settings.http.public_base_url,
    )


__all__ = [
    "Delivery",
    "Overrides",
    "Runtime",
    "UnavailableDialogueModel",
    "UnavailableWorkflowGateway",
    "build_call_host",
    "build_deliverers",
    "build_dispatcher",
    "build_runtime",
    "connect_temporal",
    "worker_identity",
]
