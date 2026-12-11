"""End-to-end scenarios on the composed system: real routes, real API and worker loops,
PostgreSQL and Temporal's time-skipping server; providers are scripted doubles."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import timedelta

import pytest
from temporalio.testing import WorkflowEnvironment

from relay.conversations.voice_host import MSG_UNAVAILABLE
from relay.dialogue.types import DialoguePurpose
from relay.domain.enums import OutboxChannel
from relay.integrations.delivery.protocol import PagePayload
from tests.e2e.harness import (
    ON_CALL_PHONE,
    PEST_VENDOR,
    PLUMBERS,
    TENANT_PHONE,
    ModelScript,
    caller_says,
    e2e_stack,
    report_issue_call,
)
from tests.testkit.realtime import text_response, tool_response
from tests.testkit.temporal import time_skipping_env

pytestmark = [pytest.mark.postgres, pytest.mark.temporal, pytest.mark.slow]

LEAK = "The pipe under my kitchen sink is leaking"


@pytest.fixture
async def env() -> AsyncIterator[WorkflowEnvironment]:
    async with time_skipping_env() as environment:
        yield environment


def leak_call_script() -> ModelScript:
    return ModelScript(
        voice=[
            tool_response(
                "Thanks, I'll file that now.",
                report_issue_call(LEAK, "plumbing"),
                first_token_s=0.05,
                per_token_s=0.0,
            ),
            text_response(
                "It's filed. We'll text you to schedule a plumber.", first_token_s=0.05,
                per_token_s=0.0,
            ),
        ]
    )  # fmt: skip


async def test_voice_report_through_vendor_and_tenant_sms_to_closed(
    pg_url: str, env: WorkflowEnvironment
) -> None:
    call_sid = "CA" + "a" * 32
    async with e2e_stack(
        pg_url, env, leak_call_script(), recognizer_scripts=[caller_says(1.5, LEAK)]
    ) as stack:
        twiml = await stack.incoming_call(call_sid)
        async with stack.media_stream(call_sid, twiml) as call:
            request = await stack.wait_row(
                "SELECT id FROM maintenance_requests WHERE unit_ref = $1", "pms:unit:301"
            )
            rid: uuid.UUID = request["id"]
            # Let the agent finish its confirmation before hanging up.
            await stack.wait_row(
                "SELECT 1 FROM conversation_events WHERE kind = 'assistant.utterance' "
                "AND payload::text LIKE '%filed%'"
            )
            await call.hang_up()
            assert call.audio_frames > 0  # the caller heard synthesized speech

        session = await stack.wait_row(
            "SELECT * FROM call_sessions WHERE carrier_call_id = $1 AND ended_at IS NOT NULL",
            call_sid,
        )
        assert session["end_reason"] == "caller_hangup"

        # Vendor offer goes out by SMS through the outbox.
        vendor_phone = PLUMBERS["pms:vendor:2001"]
        offer = await stack.wait_for_sms(vendor_phone, r"Reply YES (\d+) ")
        code = offer.group(1)
        await stack.sms(vendor_phone, f"YES {code} 1")

        # The tenant is offered the accepted window and picks it.
        await stack.wait_for_sms(TENANT_PHONE, r"Reply with the number")
        await stack.sms(TENANT_PHONE, "1")
        scheduled = await stack.wait_stage(rid, "scheduled")
        assert scheduled["assigned_vendor_ref"] == "pms:vendor:2001"

        # The visit window passes (workflow time), the vendor reports completion.
        now = await env.get_current_time()
        await env.sleep(scheduled["scheduled_end"] - now + timedelta(minutes=5))
        done = await stack.wait_for_sms(vendor_phone, r"Reply DONE (\d+)")
        await stack.sms(vendor_phone, f"DONE {done.group(1)}")

        await stack.wait_for_sms(TENANT_PHONE, r"Reply YES or NO")
        await stack.sms(TENANT_PHONE, "YES")
        closed = await stack.wait_stage(rid, "closed")
        assert closed["closed_at"] is not None

        async with stack.db.acquire() as conn:
            kinds = [
                r["kind"]
                for r in await conn.fetch(
                    "SELECT kind FROM decisions WHERE request_id = $1 ORDER BY decided_at", rid
                )
            ]
        assert kinds == ["completion", "verification"]
        assert stack.model.requests[0].purpose in (DialoguePurpose.VOICE, DialoguePurpose.CLASSIFY)
        assert stack.carrier.requests == []  # the caller hung up; no REST hangup needed


async def test_gas_smell_sms_pages_on_call_and_sends_guidance_without_llm(
    pg_url: str, env: WorkflowEnvironment
) -> None:
    async with e2e_stack(pg_url, env, ModelScript(), voice=False) as stack:
        await stack.sms(TENANT_PHONE, "I smell gas in the hallway")
        guidance = await stack.wait_for_sms(TENANT_PHONE, r"gas")
        assert guidance
        async with asyncio.timeout(30):
            while not stack.sent(OutboxChannel.PAGE):  # noqa: ASYNC110 - polls state owned by another task
                await asyncio.sleep(0.05)
        page = stack.sent(OutboxChannel.PAGE)[0]
        assert isinstance(page.payload, PagePayload)
        assert page.payload.severity == "emergency"
        # The first step of the policy's on-call chain is paged, and also texted at the
        # number the policy gives for that contact.
        assert page.payload.contact == "on-call-primary"
        await stack.wait_for_sms(ON_CALL_PHONE, r".")
        # Nobody consulted the dialogue model to answer the resident.
        purposes = {r.purpose for r in stack.model.requests}
        assert DialoguePurpose.TEXT not in purposes
        assert DialoguePurpose.VOICE not in purposes


async def test_approval_required_category_waits_for_an_approver(
    pg_url: str, env: WorkflowEnvironment
) -> None:
    mice = "There are mice in my kitchen"
    script = ModelScript(
        text=[
            tool_response("", report_issue_call(mice, "pest"), first_token_s=0.01, per_token_s=0.0),
            text_response("Thanks, I've reported it.", first_token_s=0.01, per_token_s=0.0),
        ]
    )
    async with e2e_stack(pg_url, env, script, voice=False) as stack:
        await stack.sms(TENANT_PHONE, mice)
        request = await stack.wait_row(
            "SELECT id FROM maintenance_requests WHERE stage = 'awaiting_approval'"
        )
        rid = request["id"]
        url = f"/v1/requests/{rid}/approval"
        body = {"approved": True, "reason": "pest control is covered"}

        viewer = {**stack.issuer.bearer(["operator"]), "Idempotency-Key": "ap-1"}
        r = await stack.http.post(url, json=body, headers=viewer)
        assert r.status_code == 403
        assert stack.sent(OutboxChannel.SMS, PEST_VENDOR[1]) == []

        detail = await stack.http.get(f"/v1/requests/{rid}", headers=stack.issuer.bearer())
        assert detail.json()["source"] == "workflow"
        assert [p["kind"] for p in detail.json()["live"]["pending"]] == ["approval"]

        approver = {
            **stack.issuer.bearer(["approver"], sub="approver-7", name="Avery Approver"),
            "Idempotency-Key": "ap-1",
        }
        r = await stack.http.post(url, json=body, headers=approver)
        assert r.status_code == 200, r.text
        assert r.json()["accepted"] is True
        again = await stack.http.post(url, json=body, headers=approver)
        assert again.json() == r.json()

        await stack.wait_for_sms(PEST_VENDOR[1], r"Reply YES \d+")
        async with stack.db.acquire() as conn:
            decision = await conn.fetchrow(
                "SELECT * FROM decisions WHERE request_id = $1 AND kind = 'approval'", rid
            )
            audit = await conn.fetch(
                "SELECT actor_id, details FROM audit_log WHERE action = 'approval'"
            )
        assert decision["actor_id"] == "approver-7"
        assert decision["outcome"] == "approved"
        assert [a["actor_id"] for a in audit] == ["approver-7"]
        assert audit[0]["details"]["outcome"] == "ok"


async def test_dropped_call_sends_one_follow_up_sms(pg_url: str, env: WorkflowEnvironment) -> None:
    call_sid = "CA" + "d" * 32
    script = ModelScript(
        voice=[text_response("Sorry, could you say that again?", first_token_s=0.05)]
    )
    async with e2e_stack(
        pg_url, env, script, recognizer_scripts=[caller_says(1.0, "Hi, my heater")]
    ) as stack:
        twiml = await stack.incoming_call(call_sid)
        async with stack.media_stream(call_sid, twiml) as call:
            await stack.wait_row(
                "SELECT 1 FROM call_sessions "
                "WHERE carrier_call_id = $1 AND connected_at IS NOT NULL",
                call_sid,
            )
            await asyncio.sleep(2.0)  # the caller spoke; the line then dies
            await call.drop()
        session = await stack.wait_row(
            "SELECT * FROM call_sessions WHERE carrier_call_id = $1 AND ended_at IS NOT NULL",
            call_sid,
        )
        assert session["end_reason"] == "transport_lost"
        queued = await stack.wait_row(
            "SELECT * FROM outbox WHERE recipient = $1", TENANT_PHONE, timeout_s=10
        )
        assert queued["channel"] == "sms", dict(queued)
        await stack.wait_for_sms(TENANT_PHONE, r".", timeout_s=10)
        await asyncio.sleep(1.0)  # nothing else follows
        assert len(stack.sms_bodies(TENANT_PHONE)) == 1


async def test_call_is_rejected_when_voice_is_unavailable(
    pg_url: str, env: WorkflowEnvironment
) -> None:
    async with e2e_stack(pg_url, env, ModelScript(), voice=False) as stack:
        twiml = await stack.incoming_call("CA" + "e" * 32)
        assert twiml.find("./Connect") is None
        say = twiml.find("./Say")
        assert say is not None
        assert say.text == MSG_UNAVAILABLE
        assert twiml.find("./Hangup") is not None
        caps = await stack.http.get("/v1/capabilities", headers=stack.issuer.bearer())
        assert caps.json()["voice"]["available"] is False
