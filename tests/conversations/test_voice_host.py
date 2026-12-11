"""Voice call host: admission, persistence of session events, safety, dropped-call follow-up
and the stale-call reaper. The engine is replaced by a scripted runner."""

from __future__ import annotations

import dataclasses
import uuid
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import pytest

from relay.config.capabilities import CapabilityStatus
from relay.config.settings import VoiceSettings
from relay.conversations.context import PgContextAssembler
from relay.conversations.escalation import SafetyEscalator, safety_request_id
from relay.conversations.identity import PgIdentityResolver
from relay.conversations.policy_cache import ActivePolicyCache
from relay.conversations.protocols import RouteOutcome
from relay.conversations.router import PgInboundRouter
from relay.conversations.store import PgConversationStore
from relay.conversations.voice_host import (
    MSG_BUSY,
    MSG_NOT_IN_SERVICE,
    MSG_UNAVAILABLE,
    VoiceCallHost,
    VoiceProviders,
    reap_stale_calls,
)
from relay.dialogue.types import ToolCall, ToolEffect, ToolResult
from relay.domain.enums import Channel
from relay.domain.errors import CapabilityUnavailable
from relay.policy.safety import evaluate_safety
from relay.realtime.audio import MULAW_8K
from relay.realtime.contracts import (
    AssistantTurnCommitted,
    CallConnected,
    CallDisconnected,
    CarrierCallEnded,
    EndpointReason,
    IncomingCall,
    SafetyTriggered,
    SessionEvent,
    SessionReport,
    ToolFinished,
    ToolStarted,
    TurnLatency,
    UserTurnCommitted,
    VoiceSessionConfig,
    VoiceSessionContext,
    VoiceSessionDependencies,
)
from relay.realtime.protocols import CallInfo, StopReason
from relay.storage.db import Database
from tests.conversations.support import (
    T0,
    VOICE_NUMBER,
    FakeGateway,
    FakeTransport,
    FixedClock,
    RecordingResponder,
    RecordingSummarizer,
    ScriptedRunner,
    Seeded,
    outbox_rows,
    record_sms,
    seed_tenant,
)
from tests.testkit.realtime import (
    RecordingToolExecutor,
    ScriptedDialogueModel,
    ScriptedRecognizer,
    ScriptedSynthesizer,
)

pytestmark = pytest.mark.postgres

CALLER = "+15555550133"


@dataclass
class VoiceRig:
    db: Database
    store: PgConversationStore
    clock: FixedClock
    gateway: FakeGateway
    policies: ActivePolicyCache
    available: list[bool]

    def escalator(self) -> SafetyEscalator:
        return SafetyEscalator(self.store, self.gateway)

    def host(
        self,
        runner: Any,
        *,
        max_calls: int = 2,
        config: VoiceSessionConfig | None = None,
    ) -> VoiceCallHost:
        store = self.store
        return VoiceCallHost(
            self.db,
            store,
            PgIdentityResolver(self.db, None, timedelta(hours=12), clock=self.clock),
            PgContextAssembler(self.db, store, RecordingSummarizer(), clock=self.clock),
            StaticBuilder(),
            self.policies,
            self.escalator(),
            runner,
            VoiceProviders(
                recognizer=lambda: ScriptedRecognizer([]),
                synthesizer=ScriptedSynthesizer,
                model=ScriptedDialogueModel([]),
                tools=lambda scope: RecordingToolExecutor([]),
            ),
            settings=VoiceSettings(max_concurrent_calls=max_calls),
            capability=lambda: CapabilityStatus(
                "voice", self.available[0], () if self.available[0] else ("RELAY_X",)
            ),
            session_config=config,
            clock=self.clock,
        )

    async def events(self, conversation_id: uuid.UUID) -> list[tuple[str, dict[str, object]]]:
        async with self.db.acquire() as conn:
            rows = await conn.fetch(
                "SELECT kind, payload FROM conversation_events WHERE conversation_id = $1 "
                "ORDER BY seq",
                conversation_id,
            )
        return [(r["kind"], r["payload"]) for r in rows]

    async def session(self, session_id: str) -> dict[str, object]:
        async with self.db.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM call_sessions WHERE id = $1", uuid.UUID(session_id)
            )
        return dict(row)


class StaticBuilder:
    def build(self, *, policy: object, context: object) -> str:
        return "system prompt"


@pytest.fixture
def vrig(db: Database, clock: FixedClock) -> VoiceRig:
    return VoiceRig(
        db, PgConversationStore(db, clock=clock), clock, FakeGateway(), ActivePolicyCache(db),
        [True],
    )  # fmt: skip


def incoming(call_id: str = "CA1", to: str = VOICE_NUMBER) -> IncomingCall:
    return IncomingCall(carrier="twilio", call_id=call_id, from_number=CALLER, to_number=to)


def transport_for(session_id: str, call_id: str = "CA1") -> FakeTransport:
    return FakeTransport(
        CallInfo(
            carrier="twilio",
            call_id=call_id,
            stream_id="MZ1",
            from_number=CALLER,
            to_number=VOICE_NUMBER,
            inbound_format=MULAW_8K,
            outbound_format=MULAW_8K,
            parameters={"call_session_id": session_id},
        )
    )


async def test_admission_accepts_rejects_and_limits(vrig: VoiceRig, seeded: Seeded) -> None:
    host = vrig.host(ScriptedRunner([]), max_calls=2)
    first = await host.admit(incoming("CA1"))
    assert first.accepted
    session_id = first.stream_parameters["call_session_id"]
    # A webhook retry for the same call returns the same session.
    assert (await host.admit(incoming("CA1"))).stream_parameters["call_session_id"] == session_id
    assert (await host.admit(incoming("CA2"))).accepted

    busy = await host.admit(incoming("CA3"))
    assert (busy.accepted, busy.reject_message) == (False, MSG_BUSY)
    # Admissions whose media never arrives stop counting after the hold period.
    vrig.clock.advance(timedelta(seconds=31))
    assert (await host.admit(incoming("CA3"))).accepted

    unknown = await host.admit(incoming("CA4", to="+15555550000"))
    assert (unknown.accepted, unknown.reject_message) == (False, MSG_NOT_IN_SERVICE)
    vrig.available[0] = False
    down = await host.admit(incoming("CA5"))
    assert (down.accepted, down.reject_message) == (False, MSG_UNAVAILABLE)

    row = await vrig.session(session_id)
    assert (row["carrier_call_id"], row["from_address"], row["portfolio_id"]) == (
        "CA1", CALLER, seeded.portfolio_id,
    )  # fmt: skip


def _script(clock: FixedClock) -> list[SessionEvent]:
    at = clock.now()
    call = ToolCall("tool-1", "lookup_requests", {"unit": "4B"})
    return [
        CallConnected(call=transport_for("x").call, at=at),
        AssistantTurnCommitted("g", "Thanks for calling.", "Thanks for calling.", False, at),
        UserTurnCommitted("u1", "my dishwasher is not draining", EndpointReason.PROVIDER, at, 0.9),
        ToolStarted("a1", call, ToolEffect.READ_ONLY, "tool.lookup_requests/k", at),
        ToolFinished("a1", call, ToolResult("tool-1", "no open requests"), False, at),
        AssistantTurnCommitted(
            "a1", "I can open a request for that and send a plumber", "I can open a request",
            True, at,
        ),
        TurnLatency("a1", 420.0, 610.0, 190.0, True),
        CallDisconnected(StopReason.TRANSPORT_LOST, at, "websocket closed"),
    ]  # fmt: skip


async def test_dropped_call_is_persisted_and_followed_up_once_then_continues_by_sms(
    vrig: VoiceRig, seeded: Seeded
) -> None:
    runner = ScriptedRunner(_script(vrig.clock), stop=StopReason.TRANSPORT_LOST)
    host = vrig.host(runner)
    session_id = (await host.admit(incoming())).stream_parameters["call_session_id"]
    transport = transport_for(session_id)
    await host.run_call(transport)

    assert transport.closed == 1
    assert host.active_calls == 0
    ctx = runner.contexts[0]
    assert ctx.greeting == seeded.policy.conversation.greeting
    assert "text you at this number" in ctx.fallback_utterance
    assert set(ctx.guidance) == set(seeded.policy.safety.guidance)
    assert ctx.guidance["gas"].text == seeded.policy.safety.guidance["gas"].voice

    row = await vrig.session(session_id)
    assert row["end_reason"] == "transport_lost"
    assert row["ended_at"] is not None
    assert row["connected_at"] is not None
    metrics = row["metrics"]
    assert isinstance(metrics, dict)
    assert metrics["turns"] == 1
    assert metrics["endpoint_to_first_audio_ms"]["max"] == 610.0

    conversation_id = row["conversation_id"]
    assert isinstance(conversation_id, uuid.UUID)
    events = await vrig.events(conversation_id)
    kinds = [k for k, _ in events]
    assert kinds == [
        "conversation.opened",
        "call.started",
        "identity.resolved",
        "assistant.utterance",
        "user.utterance",
        "tool.called",
        "tool.completed",
        "assistant.utterance",
        "call.ended",
        "message.queued",
    ]
    interrupted = events[7][1]
    assert interrupted["heard_text"] == "I can open a request"
    assert interrupted["interrupted"] is True

    texts = [r for r in await outbox_rows(vrig.db) if r["channel"] == "sms"]
    assert len(texts) == 1
    assert texts[0]["recipient"] == CALLER
    assert texts[0]["idempotency_key"] == f"followup/{session_id}"

    # The reaper finds nothing to do for a call the host closed.
    vrig.clock.advance(timedelta(hours=2))
    assert await reap_stale_calls(vrig.db, vrig.clock.now(), timedelta(hours=1),
                                  policies=vrig.policies) == []  # fmt: skip

    # The caller texts back from the same number: same thread, heard text in history.
    store = vrig.store
    responder = RecordingResponder(store)
    router = PgInboundRouter(
        vrig.db, store, PgIdentityResolver(vrig.db, None, timedelta(hours=12), clock=vrig.clock),
        PgContextAssembler(vrig.db, store, RecordingSummarizer(), clock=vrig.clock), responder,
        vrig.gateway, SafetyEscalator(store, vrig.gateway), vrig.policies, clock=vrig.clock,
    )  # fmt: skip
    inbound = await record_sms(
        vrig.db, seeded.portfolio_id, body="sorry, call dropped", from_number=CALLER,
        received_at=vrig.clock.now(),
    )  # fmt: skip
    assert await router.route(inbound) is RouteOutcome.DIALOGUE_REPLY
    context, _ = responder.calls[0]
    assert context.conversation_id == conversation_id
    history_text = [m.text for m in context.history]
    assert "I can open a request" in " ".join(history_text)
    assert "send a plumber" not in " ".join(history_text)
    assert history_text[-1] == "sorry, call dropped"


async def test_normal_hangup_sends_no_follow_up(vrig: VoiceRig, seeded: Seeded) -> None:
    at = vrig.clock.now()
    runner = ScriptedRunner(
        [UserTurnCommitted("u1", "thanks, bye", EndpointReason.PROVIDER, at)],
        stop=StopReason.CALLER_HANGUP,
    )
    host = vrig.host(runner)
    session_id = (await host.admit(incoming())).stream_parameters["call_session_id"]
    await host.run_call(transport_for(session_id))
    assert (await vrig.session(session_id))["end_reason"] == "caller_hangup"
    assert await outbox_rows(vrig.db) == []


async def test_twilio_stream_without_caller_number_uses_the_admitted_number(
    vrig: VoiceRig, seeded: Seeded
) -> None:
    """Twilio's Media Streams ``start`` carries no caller number; the voice webhook did, and
    admission stored it. Without it a dropped call could not be followed up by SMS."""
    at = vrig.clock.now()
    runner = ScriptedRunner(
        [CallDisconnected(StopReason.TRANSPORT_LOST, at, "websocket closed")],
        stop=StopReason.TRANSPORT_LOST,
    )
    host = vrig.host(runner)
    session_id = (await host.admit(incoming())).stream_parameters["call_session_id"]
    call = dataclasses.replace(transport_for(session_id).call, from_number=None, to_number=None)
    await host.run_call(FakeTransport(call))
    rows = await outbox_rows(vrig.db)
    assert [(r["channel"], r["recipient"]) for r in rows] == [("sms", CALLER)]


async def test_carrier_end_before_media_closes_the_session_and_frees_the_slot(
    vrig: VoiceRig, seeded: Seeded
) -> None:
    host = vrig.host(ScriptedRunner([]), max_calls=1)
    session_id = (await host.admit(incoming("CA1"))).stream_parameters["call_session_id"]
    assert not (await host.admit(incoming("CA2"))).accepted
    ended = CarrierCallEnded("twilio", "CA1", "completed")
    await host.on_call_ended(ended)
    await host.on_call_ended(ended)  # repeated delivery
    row = await vrig.session(session_id)
    assert row["ended_at"] is not None
    assert row["end_reason"] == "carrier:completed"
    assert (await host.admit(incoming("CA2"))).accepted
    # A media stream that still shows up for the ended call is dropped, not hosted, and the
    # carrier call it names is left alone.
    transport = transport_for(session_id)
    await host.run_call(transport)
    assert (transport.hangups, transport.closed) == (0, 1)
    assert await outbox_rows(vrig.db) == []


async def test_carrier_end_does_not_override_a_hosted_call(vrig: VoiceRig, seeded: Seeded) -> None:
    host = vrig.host(ScriptedRunner([], stop=StopReason.CALLER_HANGUP))
    session_id = (await host.admit(incoming("CA1"))).stream_parameters["call_session_id"]
    await host.run_call(transport_for(session_id))
    await host.on_call_ended(CarrierCallEnded("twilio", "CA1", "completed"))
    assert (await vrig.session(session_id))["end_reason"] == "caller_hangup"


async def test_provider_failure_fallback_triggers_follow_up(vrig: VoiceRig, seeded: Seeded) -> None:
    probe = vrig.host(ScriptedRunner([]))
    session_id = (await probe.admit(incoming())).stream_parameters["call_session_id"]
    org = seeded.policy.conversation.organization_name
    fallback = (
        f"I'm sorry, I'm having trouble on this line. {org} will text you at this number "
        "so we can continue."
    )
    at = vrig.clock.now()
    runner = ScriptedRunner(
        [
            AssistantTurnCommitted("f", fallback, fallback, False, at),
            CallDisconnected(StopReason.LOCAL_HANGUP, at, provider_failure=True),
        ],
        stop=StopReason.LOCAL_HANGUP,
        provider_failure=True,
    )
    await vrig.host(runner).run_call(transport_for(session_id))
    assert (await vrig.session(session_id))["end_reason"] == "local_hangup:provider_failure"
    assert [r["channel"] for r in await outbox_rows(vrig.db)] == ["sms"]


async def test_spoken_fallback_text_alone_is_not_a_provider_failure(
    vrig: VoiceRig, seeded: Seeded
) -> None:
    """The engine's explicit flag decides, not the wording of what was said."""
    probe = vrig.host(ScriptedRunner([]))
    session_id = (await probe.admit(incoming())).stream_parameters["call_session_id"]
    org = seeded.policy.conversation.organization_name
    text = f"I'm sorry, I'm having trouble on this line. {org} will text you at this number"
    at = vrig.clock.now()
    runner = ScriptedRunner(
        [AssistantTurnCommitted("f", text, text, False, at)], stop=StopReason.LOCAL_HANGUP
    )
    await vrig.host(runner).run_call(transport_for(session_id))
    assert (await vrig.session(session_id))["end_reason"] == "local_hangup"
    assert await outbox_rows(vrig.db) == []


async def test_engine_crash_ends_call_and_follows_up(vrig: VoiceRig, seeded: Seeded) -> None:
    runner = ScriptedRunner([], raises=RuntimeError("engine bug"))
    host = vrig.host(runner)
    session_id = (await host.admit(incoming())).stream_parameters["call_session_id"]
    transport = transport_for(session_id)
    await host.run_call(transport)
    assert transport.hangups == 1
    assert (await vrig.session(session_id))["end_reason"] == "session_error:provider_failure"
    assert len(await outbox_rows(vrig.db)) == 1


async def test_safety_triggered_by_unknown_caller_pages_on_call(
    vrig: VoiceRig, seeded: Seeded
) -> None:
    at = vrig.clock.now()
    text = "there is smoke coming out of the outlet"
    assessment = evaluate_safety(text, seeded.policy.safety, local_date=T0.date())
    assert assessment.is_emergency
    runner = ScriptedRunner(
        [
            UserTurnCommitted("u1", text, EndpointReason.PROVIDER, at),
            SafetyTriggered("u1", assessment, guidance_spoken=True, at=at),
        ],
        stop=StopReason.CALLER_HANGUP,
    )
    host = vrig.host(runner)
    session_id = (await host.admit(incoming())).stream_parameters["call_session_id"]
    await host.run_call(transport_for(session_id))

    rows = await outbox_rows(vrig.db)
    assert sorted((r["channel"], r["recipient"]) for r in rows) == [
        ("page", "on-call-primary"),
        ("sms", "+15555550101"),  # the on-call contact's phone, alongside the pager
        ("sms", CALLER),  # the written guidance
    ]
    conversation_id = (await vrig.session(session_id))["conversation_id"]
    assert isinstance(conversation_id, uuid.UUID)
    detected = [p for k, p in await vrig.events(conversation_id) if k == "safety.detected"]
    assert len(detected) == 1
    assert detected[0]["guidance_delivered"] is True


async def test_known_tenant_safety_reports_to_workflow(vrig: VoiceRig, seeded: Seeded) -> None:
    await seed_tenant(vrig.db, seeded.portfolio_id, name="Ana Ruiz", phone=CALLER)
    at = vrig.clock.now()
    text = "I smell gas"
    assessment = evaluate_safety(text, seeded.policy.safety, local_date=T0.date())
    runner = ScriptedRunner(
        [
            UserTurnCommitted("u1", text, EndpointReason.PROVIDER, at),
            SafetyTriggered("u1", assessment, guidance_spoken=True, at=at),
        ]
    )
    host = vrig.host(runner)
    session_id = (await host.admit(incoming())).stream_parameters["call_session_id"]
    await host.run_call(transport_for(session_id))
    assert len(vrig.gateway.reports) == 1
    report = vrig.gateway.reports[0]
    assert report.issue.description == text
    assert report.safety_precheck is not None
    assert report.safety_precheck.guidance_delivered_via == ["voice"]
    assert await outbox_rows(vrig.db) == [], "the workflow pages; guidance was spoken"


async def test_reaper_closes_orphaned_calls_with_one_follow_up(
    vrig: VoiceRig, seeded: Seeded
) -> None:
    host = vrig.host(ScriptedRunner([]))
    connected = (await host.admit(incoming("CA1"))).stream_parameters["call_session_id"]
    never = (await host.admit(incoming("CA2"))).stream_parameters["call_session_id"]
    # Simulate a host that died mid-call: conversation attached, session never closed.
    store = vrig.store
    record, _ = await store.open_or_continue(
        portfolio_id=seeded.portfolio_id, party_id=None, origin_address=CALLER,
        channel=Channel.VOICE,
        continuity_window=timedelta(days=7), reason="inbound_call",
    )  # fmt: skip
    async with vrig.db.acquire() as conn:
        await conn.execute(
            "UPDATE call_sessions SET conversation_id = $2, connected_at = $3 WHERE id = $1",
            uuid.UUID(connected),
            record.id,
            T0,
        )

    vrig.clock.advance(timedelta(minutes=30))
    assert await reap_stale_calls(vrig.db, vrig.clock.now(), timedelta(hours=1),
                                  policies=vrig.policies) == []  # fmt: skip
    vrig.clock.advance(timedelta(hours=1))
    reaped = await reap_stale_calls(
        vrig.db, vrig.clock.now(), timedelta(hours=1), policies=vrig.policies
    )
    assert sorted(map(str, reaped)) == sorted([connected, never])
    assert (await vrig.session(connected))["end_reason"] == "reaped"
    assert (await vrig.session(never))["end_reason"] == "never_connected"
    texts = await outbox_rows(vrig.db)
    assert [t["idempotency_key"] for t in texts] == [f"followup/{connected}"]
    assert await reap_stale_calls(vrig.db, vrig.clock.now(), timedelta(hours=1),
                                  policies=vrig.policies) == []  # fmt: skip


class StreamDuringCall:
    """Runner whose call, while live, sees another media stream claim the same session."""

    def __init__(self, intruders: list[tuple[VoiceCallHost, FakeTransport]]) -> None:
        self._intruders = intruders

    async def run(
        self,
        deps: VoiceSessionDependencies,
        context: VoiceSessionContext,
        config: VoiceSessionConfig,
    ) -> SessionReport:
        for host, transport in self._intruders:
            await host.run_call(transport)
        return SessionReport(deps.transport.call, StopReason.CALLER_HANGUP, 0, 0, 5.0)


async def test_second_stream_for_a_live_session_is_refused_without_ending_the_call(
    vrig: VoiceRig, seeded: Seeded
) -> None:
    """A replayed voice webhook reveals the session id; a second stream naming it -- on
    this replica or another -- must neither be hosted nor hang up the tenant's call."""
    other_replica = vrig.host(ScriptedRunner([]))
    probe = vrig.host(ScriptedRunner([]))
    session_id = (await probe.admit(incoming())).stream_parameters["call_session_id"]
    same_host_intruder = transport_for(session_id)
    other_host_intruder = transport_for(session_id)
    runner = StreamDuringCall([])
    host = vrig.host(runner)
    runner._intruders = [(host, same_host_intruder), (other_replica, other_host_intruder)]
    legit = transport_for(session_id)
    await host.run_call(legit)

    for intruder in (same_host_intruder, other_host_intruder):
        assert (intruder.hangups, intruder.closed) == (0, 1)
    assert legit.closed == 1
    assert (await vrig.session(session_id))["stream_id"] == "MZ1"
    conversation_id = (await vrig.session(session_id))["conversation_id"]
    assert isinstance(conversation_id, uuid.UUID)
    kinds = [k for k, _ in await vrig.events(conversation_id)]
    assert kinds.count("call.started") == 1


async def test_stream_for_another_carrier_call_is_refused(vrig: VoiceRig, seeded: Seeded) -> None:
    host = vrig.host(ScriptedRunner([]))
    session_id = (await host.admit(incoming("CA1"))).stream_parameters["call_session_id"]
    forged = transport_for(session_id, call_id="CA-other")
    await host.run_call(forged)
    assert (forged.hangups, forged.closed) == (0, 1)
    assert (await vrig.session(session_id))["stream_id"] is None
    # The real stream can still claim its session afterwards.
    legit = transport_for(session_id)
    await host.run_call(legit)
    assert (await vrig.session(session_id))["stream_id"] == "MZ1"


async def test_call_reaching_the_time_limit_gets_the_promised_text(
    vrig: VoiceRig, seeded: Seeded
) -> None:
    """The closing line at ``max_call_s`` says "we'll follow up by text"; the text must
    come, worded for a time limit rather than a dropped call."""
    runner = ScriptedRunner(
        [], stop=StopReason.LOCAL_HANGUP, duration_s=120.4, ended_by="max_duration"
    )
    host = vrig.host(runner, config=VoiceSessionConfig(max_call_s=120))
    session_id = (await host.admit(incoming())).stream_parameters["call_session_id"]
    await host.run_call(transport_for(session_id))
    assert "follow up by text" in runner.contexts[0].closing_utterance
    assert (await vrig.session(session_id))["end_reason"] == "local_hangup:max_duration"
    rows = await outbox_rows(vrig.db)
    assert [(r["channel"], r["recipient"]) for r in rows] == [("sms", CALLER)]
    assert "time limit" in rows[0]["payload"]["body"]
    assert rows[0]["idempotency_key"] == f"followup/{session_id}"


async def test_call_ending_before_the_time_limit_sends_no_text(
    vrig: VoiceRig, seeded: Seeded
) -> None:
    runner = ScriptedRunner([], stop=StopReason.LOCAL_HANGUP, duration_s=119.0)
    host = vrig.host(runner, config=VoiceSessionConfig(max_call_s=120))
    session_id = (await host.admit(incoming())).stream_parameters["call_session_id"]
    await host.run_call(transport_for(session_id))
    assert (await vrig.session(session_id))["end_reason"] == "local_hangup"
    assert await outbox_rows(vrig.db) == []


async def test_long_call_ended_by_the_caller_is_not_treated_as_the_time_limit(
    vrig: VoiceRig, seeded: Seeded
) -> None:
    """The time-limit text follows the engine's explicit cause, not the call's length: a
    caller who hangs up after ``max_call_s`` (the report's clock starts before the stream)
    was never told a text would follow."""
    runner = ScriptedRunner([], stop=StopReason.CALLER_HANGUP, duration_s=121.0)
    host = vrig.host(runner, config=VoiceSessionConfig(max_call_s=120))
    session_id = (await host.admit(incoming())).stream_parameters["call_session_id"]
    await host.run_call(transport_for(session_id))
    assert (await vrig.session(session_id))["end_reason"] == "caller_hangup"
    assert await outbox_rows(vrig.db) == []


def _emergency_call(clock: FixedClock, policy: Any, text: str = "I smell gas") -> ScriptedRunner:
    at = clock.now()
    assessment = evaluate_safety(text, policy.safety, local_date=at.date())
    assert assessment.is_emergency
    return ScriptedRunner(
        [
            UserTurnCommitted("u1", text, EndpointReason.PROVIDER, at),
            SafetyTriggered("u1", assessment, guidance_spoken=True, at=at),
        ]
    )


async def test_voice_emergency_during_workflow_outage_is_reported_later(
    vrig: VoiceRig, seeded: Seeded
) -> None:
    """The text path retries through its inbox row; a call has no such row. The owed
    report lives in the conversation log and the worker's sweep creates the request."""
    await seed_tenant(vrig.db, seeded.portfolio_id, name="Ana Ruiz", phone=CALLER)
    vrig.gateway.fail_reports = CapabilityUnavailable("workflows", "connection refused")
    host = vrig.host(_emergency_call(vrig.clock, seeded.policy))
    session_id = (await host.admit(incoming())).stream_parameters["call_session_id"]
    await host.run_call(transport_for(session_id))

    rows = await outbox_rows(vrig.db)
    assert sorted((r["channel"], r["recipient"]) for r in rows) == [
        ("page", "on-call-primary"),
        ("sms", "+15555550101"),
        ("sms", CALLER),
    ]
    assert vrig.gateway.reports == []
    conversation_id = (await vrig.session(session_id))["conversation_id"]
    assert isinstance(conversation_id, uuid.UUID)
    assert "handoff.requested" in [k for k, _ in await vrig.events(conversation_id)]

    escalator = vrig.escalator()
    now = vrig.clock.now()
    assert await escalator.retry_pending_reports(vrig.policies, now=now) == 0
    vrig.gateway.fail_reports = None
    assert await escalator.retry_pending_reports(vrig.policies, now=now) == 1
    assert await escalator.retry_pending_reports(vrig.policies, now=now) == 0

    [report] = vrig.gateway.started()
    assert report.request_id == str(safety_request_id(conversation_id, "gas-odor"))
    assert report.issue.description == "I smell gas"
    assert report.issue.reported_via == "voice"
    assert report.issue.source_event_id == f"{session_id}/u1"
    assert report.unit_label == "Unit 4B"
    assert report.contact.phone == CALLER
    assert report.safety_precheck is not None
    # Spoken on the call and texted by the direct path: the workflow must not text again.
    assert sorted(report.safety_precheck.guidance_delivered_via) == ["sms", "voice"]
    assert len(await outbox_rows(vrig.db)) == len(rows), "nobody is paged twice"
    linked = [p for k, p in await vrig.events(conversation_id) if k == "request.linked"]
    assert [(p["relation"], p["request_id"]) for p in linked] == [("created", report.request_id)]


async def test_emergency_on_a_later_call_after_the_request_closed_is_reported_again(
    vrig: VoiceRig, seeded: Seeded
) -> None:
    await seed_tenant(vrig.db, seeded.portfolio_id, name="Ana Ruiz", phone=CALLER)
    host = vrig.host(_emergency_call(vrig.clock, seeded.policy))
    first = (await host.admit(incoming("CA1"))).stream_parameters["call_session_id"]
    await host.run_call(transport_for(first, call_id="CA1"))
    conversation_id = (await vrig.session(first))["conversation_id"]
    assert isinstance(conversation_id, uuid.UUID)
    vrig.gateway.close(str(safety_request_id(conversation_id, "gas-odor")))

    vrig.clock.advance(timedelta(days=2))
    host = vrig.host(_emergency_call(vrig.clock, seeded.policy, "I smell gas again"))
    second = (await host.admit(incoming("CA2"))).stream_parameters["call_session_id"]
    await host.run_call(transport_for(second, call_id="CA2"))
    assert (await vrig.session(second))["conversation_id"] == conversation_id
    assert [r.request_id for r in vrig.gateway.started()] == [
        str(safety_request_id(conversation_id, "gas-odor")),
        str(safety_request_id(conversation_id, "gas-odor", 1)),
    ]


async def test_voice_escalation_is_retried_after_a_transient_failure(
    vrig: VoiceRig, seeded: Seeded
) -> None:
    class FlakyEscalator(SafetyEscalator):
        failures = 1

        async def escalate(self, d: Any, *, path: str = "detection") -> Any:
            if self.failures:
                self.failures -= 1
                raise ConnectionResetError("database connection lost")
            return await super().escalate(d, path=path)

    escalator = FlakyEscalator(vrig.store, vrig.gateway)
    vrig.escalator = lambda: escalator  # type: ignore[method-assign]
    host = vrig.host(_emergency_call(vrig.clock, seeded.policy, "there is a fire in the hall"))
    session_id = (await host.admit(incoming())).stream_parameters["call_session_id"]
    await host.run_call(transport_for(session_id))
    assert escalator.failures == 0
    assert sorted(r["channel"] for r in await outbox_rows(vrig.db)) == ["page", "sms", "sms"]
    metrics = (await vrig.session(session_id))["metrics"]
    assert isinstance(metrics, dict)
    assert metrics["persist_failures"] == 0
