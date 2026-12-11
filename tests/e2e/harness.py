"""End-to-end stack for tests: the real API (uvicorn on an ephemeral loopback port) and the
real worker loops, on PostgreSQL and Temporal's time-skipping test server.

Only the outermost provider seams are doubles, all named as such: the speech recognizer and
synthesizer and the dialogue model (``tests.testkit.realtime``), the property-management
system (``E2EPms``), the outbound deliverers (``RecordingDeliverer``), the OIDC issuer
(``tests.app.oidc``) and the carrier REST API (``httpx.MockTransport``). Carriers are
played by the test: it signs webhooks with the account auth token as Twilio does and speaks
the documented Media Streams messages over a real WebSocket.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import itertools
import json
import re
import uuid
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlsplit
from xml.etree import ElementTree as ET

import httpx
from temporalio.testing import WorkflowEnvironment
from websockets.asyncio.client import ClientConnection, connect

from relay.app.api import create_app
from relay.app.wiring import Overrides
from relay.app.worker import Backoff, run_worker
from relay.config.settings import Settings
from relay.conversations.router import InboxSettings
from relay.dialogue.types import DialoguePurpose, DialogueRequest, TextPart, ToolCall
from relay.domain.enums import OutboxChannel
from relay.domain.refs import ExternalRef
from relay.integrations.delivery.dispatcher import DispatcherConfig
from relay.integrations.delivery.protocol import DeliveryReceipt, OutboxItem
from relay.integrations.pms.protocol import (
    LeaseRecord,
    LeaseStatus,
    OpenWorkItem,
    PropertyRecord,
    ServiceRequestDraft,
    TenantRecord,
    UnitRecord,
    VendorRecord,
    WorkOrderDraft,
    WorkUpdate,
)
from relay.integrations.signatures import twilio_signature
from relay.policy import store as policy_store
from relay.realtime.audio import FRAME_MS, MULAW_8K
from relay.realtime.contracts import VoiceSessionConfig
from relay.realtime.protocols import EndOfTurn, RecognitionEvent, SpeechStarted, TranscriptUpdate
from relay.storage.db import Database
from tests.app.oidc import AUDIENCE, ISSUER, TestIssuer
from tests.app.server import running_server
from tests.testkit.realtime import (
    ScriptedDialogueModel,
    ScriptedRecognizer,
    ScriptedResponse,
    ScriptedSynthesizer,
    text_response,
    tool_response,
)
from tests.workflows.fakes import EXAMPLE_POLICY

PUBLIC = "https://relay.example.test"
TWILIO_AUTH_TOKEN = "test-twilio-auth-token"
TWILIO_ACCOUNT_SID = "AC" + "0" * 32
SMS_NUMBER = "+15555550199"
VOICE_NUMBER = "+15555550198"
TENANT_PHONE = "+15555550150"
TENANT_REF = "pms:tenant:7001"
UNIT_REF = "pms:unit:301"
PROPERTY_REF = "pms:property:100"
PLUMBERS = {"pms:vendor:2001": "+15555550161", "pms:vendor:2002": "+15555550162"}
PEST_VENDOR = ("pms:vendor:2501", "+15555550171")
ON_CALL_PHONE = "+15555550101"


def e2e_policy_text() -> str:
    """The example policy without quiet hours, so delivery does not depend on the time of
    day the suite runs."""
    text = EXAMPLE_POLICY.read_text(encoding="utf-8")
    without = re.sub(r"(?m)^\s*quiet_hours:.*\n", "", text)
    assert without != text
    return without


# --- provider doubles -------------------------------------------------------------------------


class E2EPms:
    """In-memory property-management system (test double): one tenant with an active lease,
    plumbing and pest vendors; creates are idempotent on their marker."""

    system = "pms"

    def __init__(self) -> None:
        unit = ExternalRef.parse(UNIT_REF)
        prop = ExternalRef.parse(PROPERTY_REF)
        tenant = ExternalRef.parse(TENANT_REF)
        lease = ExternalRef("pms", "lease", "8001")
        self.tenant = TenantRecord(tenant, "Jordan", "Resident", (TENANT_PHONE,), (), (lease,))
        self.lease = LeaseRecord(lease, unit, prop, (tenant,), LeaseStatus.ACTIVE, None, None)
        self.unit = UnitRecord(unit, prop, "301", None)
        self.property = PropertyRecord(prop, "Elm Court", None)
        self.vendors = [
            VendorRecord(
                ExternalRef.parse(ref), f"Plumber {ref[-4:]}", (phone,), (), ("plumbing",), True
            )
            for ref, phone in PLUMBERS.items()
        ]
        self.vendors.append(
            VendorRecord(
                ExternalRef.parse(PEST_VENDOR[0]), "Pest Co", (PEST_VENDOR[1],), (), ("pest",), True
            )
        )  # fmt: skip
        self.created: dict[str, ExternalRef] = {}
        self.updates: list[tuple[ExternalRef, WorkUpdate]] = []

    async def find_tenants(
        self, *, phone: str | None = None, email: str | None = None
    ) -> Sequence[TenantRecord]:
        return [self.tenant] if phone in self.tenant.phones else []

    async def leases_for_tenant(self, tenant_ref: ExternalRef) -> Sequence[LeaseRecord]:
        return [self.lease] if tenant_ref == self.tenant.ref else []

    async def get_unit(self, unit_ref: ExternalRef) -> UnitRecord:
        return self.unit

    async def get_property(self, property_ref: ExternalRef) -> PropertyRecord:
        return self.property

    async def get_vendor(self, vendor_ref: ExternalRef) -> VendorRecord:
        return next(v for v in self.vendors if v.ref == vendor_ref)

    async def list_vendors(self) -> Sequence[VendorRecord]:
        return list(self.vendors)

    async def open_work_for_unit(self, unit_ref: ExternalRef) -> Sequence[OpenWorkItem]:
        return []

    def _create(self, marker: str, kind: str) -> ExternalRef:
        return self.created.setdefault(marker, ExternalRef("pms", kind, str(len(self.created) + 1)))

    async def create_service_request(self, draft: ServiceRequestDraft) -> ExternalRef:
        return self._create(draft.idempotency_marker, "task")

    async def create_work_order(self, draft: WorkOrderDraft) -> ExternalRef:
        return self._create(draft.idempotency_marker, "workorder")

    async def update_service_request(self, ref: ExternalRef, update: WorkUpdate) -> None:
        self.updates.append((ref, update))

    async def update_work_order(self, ref: ExternalRef, update: WorkUpdate) -> None:
        self.updates.append((ref, update))


@dataclass
class RecordingDeliverer:
    """Outbound deliverer double: accepts every item and records it."""

    channel: OutboxChannel
    provider: str = "recording"
    idempotent_retries: bool = True
    items: list[OutboxItem] = field(default_factory=list)
    _ids: Any = field(default_factory=lambda: itertools.count(1))

    async def deliver(self, item: OutboxItem) -> DeliveryReceipt:
        self.items.append(item)
        return DeliveryReceipt(
            provider=self.provider,
            provider_message_id=f"{self.channel.value}-{next(self._ids)}",
            accepted_at=datetime.now(UTC),
        )

    async def find_previous_delivery(self, item: OutboxItem) -> DeliveryReceipt | None:
        return None


@dataclass
class CarrierRest:
    """Carrier REST API double (httpx.MockTransport): records and accepts."""

    requests: list[httpx.Request] = field(default_factory=list)

    def handle(self, request: httpx.Request) -> httpx.Response:
        request.read()
        self.requests.append(request)
        return httpx.Response(200, json={"sid": "CA-test", "status": "completed"})


# --- scripted model ----------------------------------------------------------------------------


Reply = Callable[[DialogueRequest, int], ScriptedResponse]


def classification_for(description: str) -> dict[str, Any]:
    text = description.lower()
    if "mice" in text or "mouse" in text:
        return {
            "category": "pest",
            "severity": "routine",
            "confidence": 0.9,
            "rationale": "Rodents.",
        }
    if "gas" in text:
        return {
            "category": "other",
            "severity": "emergency",
            "confidence": 0.9,
            "rationale": "Gas.",
        }
    return {"category": "plumbing", "severity": "routine", "confidence": 0.9, "rationale": "Leak."}


@dataclass
class ModelScript:
    """Per-purpose scripted replies for the dialogue model double. ``voice`` and ``text``
    are consumed in order; classification answers from the issue text."""

    voice: list[ScriptedResponse] = field(default_factory=list)
    text: list[ScriptedResponse] = field(default_factory=list)
    seen: dict[DialoguePurpose, int] = field(default_factory=dict)

    def __call__(self, request: DialogueRequest, _index: int) -> ScriptedResponse:
        n = self.seen.get(request.purpose, 0)
        self.seen[request.purpose] = n + 1
        if request.purpose is DialoguePurpose.CLASSIFY:
            issue = " ".join(
                p.text for m in request.messages for p in m.parts if isinstance(p, TextPart)
            )
            call = ToolCall(f"cls-{n}", "record_classification", classification_for(issue))
            return tool_response("", call, first_token_s=0.01, per_token_s=0.0)
        if request.purpose is DialoguePurpose.SUMMARIZE:
            return text_response("Summary.", first_token_s=0.01, per_token_s=0.0)
        queue = self.voice if request.purpose is DialoguePurpose.VOICE else self.text
        if n < len(queue):
            return queue[n]
        return text_response("Is there anything else?", first_token_s=0.05, per_token_s=0.0)


def report_issue_call(description: str, category: str, call_id: str = "tool-1") -> ToolCall:
    return ToolCall(
        call_id,
        "report_issue",
        {
            "description": description,
            "confirmed_with_caller": True,
            "category_hint": category,
            "permission_to_enter": True,
        },
    )


def caller_says(
    at: float, text: str, duration: float = 0.5
) -> list[tuple[float, RecognitionEvent]]:
    end = at + duration
    return [
        (at, SpeechStarted(int(at * 1000))),
        (end, TranscriptUpdate(text, len(text), int(at * 1000), int(end * 1000), 0.95)),
        (end + 0.05, EndOfTurn(int((end + 0.05) * 1000), text, 0.95)),
    ]


# --- the stack -----------------------------------------------------------------------------------


def stack_settings(pg_url: str, *, voice: bool = True, task_queue: str = "relay-e2e") -> Settings:
    values: dict[str, Any] = {
        "database": {"url": pg_url},
        "http": {"public_base_url": PUBLIC},
        "temporal": {"address": "time-skipping-test-server", "task_queue": task_queue},
        "twilio": {
            "account_sid": TWILIO_ACCOUNT_SID,
            "auth_token": TWILIO_AUTH_TOKEN,
            "from_number": SMS_NUMBER,
        },
        "oidc": {"issuer": ISSUER, "audience": AUDIENCE},
        # Test placeholders: they make the capabilities available; the providers themselves
        # are replaced by doubles through Overrides.
        "anthropic": {"api_key": "test-anthropic-key"},
        "paging": {"pagerduty_routing_key": "test-routing-key"},
    }
    if voice:
        values["deepgram"] = {"api_key": "test-deepgram-key"}
        values["elevenlabs"] = {"api_key": "test-elevenlabs-key", "voice_id": "test-voice"}
    return Settings(**values)


@dataclass
class Stack:
    env: WorkflowEnvironment
    db: Database
    base_url: str
    http: httpx.AsyncClient
    issuer: TestIssuer
    pms: E2EPms
    model: ScriptedDialogueModel
    deliverers: dict[OutboxChannel, RecordingDeliverer]
    carrier: CarrierRest
    portfolio_id: uuid.UUID
    recognizer_scripts: list[list[tuple[float, RecognitionEvent]]]

    # --- carriers ---------------------------------------------------------------------------

    async def post_signed(self, path: str, form: dict[str, str]) -> httpx.Response:
        signature = twilio_signature(TWILIO_AUTH_TOKEN, PUBLIC + path, form)
        return await self.http.post(path, data=form, headers={"X-Twilio-Signature": signature})

    async def sms(self, from_number: str, body: str) -> None:
        sid = "SM" + uuid.uuid4().hex
        form = {
            "MessageSid": sid,
            "SmsMessageSid": sid,
            "AccountSid": TWILIO_ACCOUNT_SID,
            "From": from_number,
            "To": SMS_NUMBER,
            "Body": body,
            "NumMedia": "0",
        }
        r = await self.post_signed("/webhooks/twilio/sms", form)
        assert r.status_code == 200, r.text

    async def incoming_call(self, call_sid: str, from_number: str = TENANT_PHONE) -> ET.Element:
        form = {
            "CallSid": call_sid,
            "AccountSid": TWILIO_ACCOUNT_SID,
            "From": from_number,
            "To": VOICE_NUMBER,
            "CallStatus": "ringing",
            "Direction": "inbound",
        }
        r = await self.post_signed("/voice/twilio/inbound", form)
        assert r.status_code == 200, r.text
        return ET.fromstring(r.content)

    @contextlib.asynccontextmanager
    async def media_stream(self, call_sid: str, twiml: ET.Element) -> AsyncIterator[TwilioCall]:
        stream = twiml.find("./Connect/Stream")
        assert stream is not None, ET.tostring(twiml)
        params = {p.attrib["name"]: p.attrib["value"] for p in stream.findall("Parameter")}
        signature = twilio_signature(TWILIO_AUTH_TOKEN, stream.attrib["url"])
        # Each admitted call has its own Stream URL; connect to exactly the path Relay issued.
        uri = f"ws://{self.base_url}{urlsplit(stream.attrib['url']).path}"
        async with connect(uri, additional_headers={"X-Twilio-Signature": signature}) as ws:
            call = TwilioCall(ws, call_sid, "MZ" + uuid.uuid4().hex)
            await call.start(params)
            try:
                yield call
            finally:
                await call.stop_media()

    # --- observation ------------------------------------------------------------------------

    def sent(self, channel: OutboxChannel, to: str | None = None) -> list[OutboxItem]:
        return [i for i in self.deliverers[channel].items if to is None or i.recipient == to]

    def sms_bodies(self, to: str) -> list[str]:
        out = []
        for item in self.sent(OutboxChannel.SMS, to):
            body = getattr(item.payload, "body", None)
            assert isinstance(body, str)
            out.append(body)
        return out

    async def wait_for_sms(self, to: str, pattern: str, *, timeout_s: float = 30) -> re.Match[str]:
        regex = re.compile(pattern, re.I)
        async with asyncio.timeout(timeout_s):
            while True:
                for body in self.sms_bodies(to):
                    found = regex.search(body)
                    if found:
                        return found
                await asyncio.sleep(0.05)

    async def wait_row(self, sql: str, *args: Any, timeout_s: float = 30) -> Any:
        async with asyncio.timeout(timeout_s):
            while True:
                async with self.db.acquire() as conn:
                    row = await conn.fetchrow(sql, *args)
                if row is not None:
                    return row
                await asyncio.sleep(0.05)

    async def wait_stage(self, request_id: uuid.UUID, stage: str, *, timeout_s: float = 30) -> Any:
        return await self.wait_row(
            "SELECT * FROM maintenance_requests WHERE id = $1 AND stage = $2",
            request_id,
            stage,
            timeout_s=timeout_s,
        )


class TwilioCall:
    """The carrier side of a Media Streams WebSocket (documented message formats): sends
    ``connected``/``start``, 20 ms of silence every 20 ms, acknowledges marks as played, and
    ``stop`` on hangup."""

    def __init__(self, ws: ClientConnection, call_sid: str, stream_sid: str) -> None:
        self.ws = ws
        self.call_sid = call_sid
        self.stream_sid = stream_sid
        self.received: list[dict[str, Any]] = []
        self._seq = itertools.count(1)
        self._tasks: list[asyncio.Task[None]] = []

    async def _send(self, message: dict[str, Any]) -> None:
        await self.ws.send(json.dumps(message))

    async def start(self, params: dict[str, str]) -> None:
        await self._send({"event": "connected", "protocol": "Call", "version": "1.0.0"})
        await self._send(
            {
                "event": "start",
                "sequenceNumber": str(next(self._seq)),
                "start": {
                    "accountSid": TWILIO_ACCOUNT_SID,
                    "streamSid": self.stream_sid,
                    "callSid": self.call_sid,
                    "tracks": ["inbound"],
                    "mediaFormat": {"encoding": "audio/x-mulaw", "sampleRate": 8000, "channels": 1},
                    "customParameters": params,
                },
                "streamSid": self.stream_sid,
            }
        )
        self._tasks = [
            asyncio.create_task(self._media()),
            asyncio.create_task(self._receive()),
        ]

    async def _media(self) -> None:
        silence = base64.b64encode(b"\xff" * MULAW_8K.bytes_for_ms(FRAME_MS)).decode()
        chunk = 0
        with contextlib.suppress(Exception):
            while True:
                chunk += 1
                await self._send(
                    {
                        "event": "media",
                        "sequenceNumber": str(next(self._seq)),
                        "media": {
                            "track": "inbound",
                            "chunk": str(chunk),
                            "timestamp": str(chunk * FRAME_MS),
                            "payload": silence,
                        },
                        "streamSid": self.stream_sid,
                    }
                )
                await asyncio.sleep(FRAME_MS / 1000)

    async def _receive(self) -> None:
        with contextlib.suppress(Exception):
            async for raw in self.ws:
                message = json.loads(raw)
                self.received.append(message)
                if message.get("event") == "mark":
                    await self._send(
                        {
                            "event": "mark",
                            "sequenceNumber": str(next(self._seq)),
                            "streamSid": self.stream_sid,
                            "mark": message["mark"],
                        }
                    )

    @property
    def audio_frames(self) -> int:
        return sum(1 for m in self.received if m.get("event") == "media")

    async def hang_up(self) -> None:
        """Caller hangs up: Twilio sends ``stop`` and the server closes the socket."""
        await self.stop_media()
        await self._send(
            {
                "event": "stop",
                "sequenceNumber": str(next(self._seq)),
                "stop": {"accountSid": TWILIO_ACCOUNT_SID, "callSid": self.call_sid},
                "streamSid": self.stream_sid,
            }
        )
        with contextlib.suppress(Exception):
            async with asyncio.timeout(10):
                await self.ws.wait_closed()

    async def drop(self) -> None:
        """The connection dies without a ``stop`` (network loss)."""
        await self.stop_media()
        self.ws.transport.abort()

    async def stop_media(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(BaseException):
                await task
        self._tasks = []


@contextlib.asynccontextmanager
async def e2e_stack(
    pg_url: str,
    env: WorkflowEnvironment,
    script: ModelScript,
    *,
    voice: bool = True,
    recognizer_scripts: Sequence[list[tuple[float, RecognitionEvent]]] = (),
) -> AsyncIterator[Stack]:
    task_queue = f"relay-e2e-{uuid.uuid4().hex[:8]}"
    settings = stack_settings(pg_url, voice=voice, task_queue=task_queue)
    db = await Database.connect(pg_url)
    portfolio_id = uuid.uuid4()
    async with db.transaction() as conn:
        await conn.execute(
            "INSERT INTO portfolios (id, slug, display_name, pms_system) "
            "VALUES ($1, 'example-portfolio', 'Example', 'pms')",
            portfolio_id,
        )
        await policy_store.publish(
            conn, portfolio_id, e2e_policy_text(), published_by="e2e", activate=True
        )
        await conn.execute(
            "INSERT INTO channel_endpoints (channel, address, portfolio_id, provider) "
            "VALUES ('sms', $1, $3, 'twilio'), ('voice', $2, $3, 'twilio')",
            SMS_NUMBER,
            VOICE_NUMBER,
            portfolio_id,
        )
    pms = E2EPms()
    model = ScriptedDialogueModel(script)
    deliverers = {ch: RecordingDeliverer(ch) for ch in OutboxChannel}
    carrier = CarrierRest()
    issuer = TestIssuer()
    scripts = [list(s) for s in recognizer_scripts]
    pending = list(scripts)

    def recognizer() -> ScriptedRecognizer:
        return ScriptedRecognizer(pending.pop(0) if pending else [])

    fast_inbox = InboxSettings(
        poll_interval=timedelta(milliseconds=50), backoff_base=timedelta(milliseconds=100)
    )
    fast_outbox = DispatcherConfig(poll_interval_s=0.05, backoff_base_s=0.1)
    common: dict[str, Any] = {
        "temporal_client": env.client,
        "dialogue_model": model,
        "pms": pms,
        "inbox": fast_inbox,
        "dispatcher": fast_outbox,
    }
    api_overrides = Overrides(
        **common,
        recognizer=recognizer,
        synthesizer=lambda: ScriptedSynthesizer(ms_per_char=10, first_audio_ms=20),
        carrier_http=httpx.AsyncClient(transport=httpx.MockTransport(carrier.handle)),
        session_config=VoiceSessionConfig(max_call_s=120),
    )
    worker_overrides = Overrides(**common, deliverers=deliverers)
    app = create_app(settings, overrides=api_overrides, oidc_http=issuer.http())
    stop = asyncio.Event()
    worker = asyncio.create_task(
        run_worker(settings, stop, overrides=worker_overrides, backoff=Backoff(0.05, 0.5))
    )
    try:
        async with (
            running_server(app) as (address, _server),
            httpx.AsyncClient(base_url=f"http://{address}", timeout=30) as http,
        ):
            yield Stack(
                env, db, address, http, issuer, pms, model, deliverers, carrier, portfolio_id,
                scripts,
            )  # fmt: skip
    finally:
        stop.set()
        try:
            async with asyncio.timeout(30):
                stats = await worker
            failures = {name: s.failures for name, s in stats.items() if s.failures}
            assert not failures, f"worker loops failed: {failures}"
        finally:
            assert api_overrides.carrier_http is not None
            await api_overrides.carrier_http.aclose()
            await db.close()
