"""Operator API against the real application on PostgreSQL: reads, role enforcement,
idempotent commands with audit rows, portfolio scoping and policy management."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from relay.domain.errors import CapabilityUnavailable, NotFound, ProviderError
from relay.workflows.contracts import (
    CommandResult,
    PendingAction,
    RequestSnapshot,
    TimeWindow,
)
from tests.app.conftest import Api
from tests.conversations.support import seed_request

pytestmark = pytest.mark.postgres

EXAMPLE_POLICY = Path(__file__).parents[2] / "examples" / "policy" / "portfolio.example.yaml"
T0 = datetime(2026, 3, 2, 15, 0, tzinfo=UTC)


async def _request(api: Api, *, portfolio: uuid.UUID | None = None, **kwargs: object) -> uuid.UUID:
    return await seed_request(
        api.db,
        portfolio or api.seeded.portfolio_id,
        unit_ref="pms:unit:4b",
        **kwargs,  # type: ignore[arg-type]
    )


def _snapshot(request_id: uuid.UUID) -> RequestSnapshot:
    return RequestSnapshot(
        request_id=str(request_id),
        workflow_id=f"maintenance-{request_id}",
        stage="awaiting_approval",
        severity="routine",
        category="pest",
        title="Mice in the kitchen",
        policy_version=1,
        pending=[PendingAction("approval", T0, T0 + timedelta(hours=4), "pest control")],
        timeline=[],
        vendor_ref=None,
        schedule=TimeWindow(T0 + timedelta(days=1), T0 + timedelta(days=1, hours=2)),
        duplicate_of=None,
        flags=["needs_approval"],
    )


# --- authentication -----------------------------------------------------------------------------


async def test_missing_and_invalid_tokens_are_401(api: Api) -> None:
    r = await api.client.get("/v1/requests")
    assert r.status_code == 401
    assert r.json()["code"] == "unauthenticated"
    assert r.headers["www-authenticate"].startswith("Bearer")
    r = await api.client.get("/v1/requests", headers={"Authorization": "Bearer not-a-jwt"})
    assert r.status_code == 401
    expired = api.auth("viewer", expires_in=-600)
    assert (await api.client.get("/v1/requests", headers=expired)).status_code == 401


async def test_token_without_relay_roles_is_403(api: Api) -> None:
    r = await api.client.get("/v1/requests", headers=api.issuer.bearer(["something-else"]))
    assert r.status_code == 403
    assert r.json()["code"] == "forbidden"


async def test_token_without_portfolio_claim_is_403_everywhere(api: Api) -> None:
    # An issuer without the portfolio mapper: valid signature, every role, no scope. It must
    # not see or command any portfolio.
    rid = await _request(api)
    unscoped = api.auth("admin", "approver", "operator", "viewer", portfolios=None)
    for method, path in [
        ("GET", "/v1/requests"),
        ("GET", f"/v1/requests/{rid}"),
        ("GET", "/v1/portfolios"),
        ("GET", "/v1/capabilities"),
        ("POST", f"/v1/requests/{rid}/cancel"),
    ]:
        r = await api.client.request(
            method, path, headers={**unscoped, "Idempotency-Key": "k"}, json={"reason": "x"}
        )
        assert r.status_code == 403, (path, r.text)
        assert r.json()["code"] == "forbidden"
        assert "relay_portfolios" in r.json()["message"]
    assert api.gateway.commands == []
    async with api.client.stream("GET", "/v1/stream", headers=unscoped) as stream:
        assert stream.status_code == 403


# --- reads --------------------------------------------------------------------------------------


async def test_capabilities_and_portfolios(api: Api) -> None:
    r = await api.client.get("/v1/capabilities", headers=api.auth())
    assert r.status_code == 200
    caps = r.json()
    assert caps["database"]["available"] is True
    assert caps["operator_auth"]["available"] is True
    assert caps["voice"]["available"] is False
    assert caps["messaging.sms"]["missing"]
    assert "portfolio scope required" in caps["operator_auth"]["detail"]
    assert "detail" not in caps["voice"]

    r = await api.client.get("/v1/portfolios", headers=api.auth())
    assert [(p["slug"], p["active_policy_version"]) for p in r.json()] == [
        ("example-portfolio", 1),
        ("other-portfolio", None),
    ]
    scoped = api.auth(portfolios=["other-portfolio"])
    r = await api.client.get("/v1/portfolios", headers=scoped)
    assert [p["slug"] for p in r.json()] == ["other-portfolio"]


async def test_request_list_filters_and_cursor_pagination(api: Api) -> None:
    ids = [await _request(api, title=f"Issue {i}") for i in range(5)]
    closed = await _request(api, stage="closed", title="Done")
    async with api.db.acquire() as conn:
        await conn.execute(
            "UPDATE maintenance_requests SET closed_at = now() WHERE id = $1", closed
        )
        # Distinct, increasing creation times so the order is deterministic.
        for n, rid in enumerate([*ids, closed]):
            await conn.execute(
                "UPDATE maintenance_requests SET created_at = $2 WHERE id = $1",
                rid,
                T0 + timedelta(minutes=n),
            )
    await _request(api, portfolio=api.other_portfolio, title="Elsewhere")

    seen: list[str] = []
    cursor = None
    while True:
        params: dict[str, str | int] = {"limit": 2, "portfolio": "example-portfolio"}
        if cursor:
            params["cursor"] = cursor
        r = await api.client.get("/v1/requests", params=params, headers=api.auth())
        assert r.status_code == 200, r.text
        page = r.json()
        seen += [item["title"] for item in page["items"]]
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert seen == ["Done", "Issue 4", "Issue 3", "Issue 2", "Issue 1", "Issue 0"]

    r = await api.client.get("/v1/requests", params={"open": "true"}, headers=api.auth())
    assert "Done" not in [i["title"] for i in r.json()["items"]]
    r = await api.client.get(
        "/v1/requests", params=[("stage", "closed"), ("stage", "cancelled")], headers=api.auth()
    )
    assert [i["title"] for i in r.json()["items"]] == ["Done"]
    r = await api.client.get("/v1/requests", params={"stage": "bogus"}, headers=api.auth())
    assert r.status_code == 400
    assert r.json()["code"] == "invalid_input"
    r = await api.client.get("/v1/requests", params={"cursor": "%%%"}, headers=api.auth())
    assert r.status_code == 400

    scoped = api.auth(portfolios=["other-portfolio"])
    r = await api.client.get("/v1/requests", headers=scoped)
    assert [i["title"] for i in r.json()["items"]] == ["Elsewhere"]


async def test_request_detail_live_and_fallbacks(api: Api) -> None:
    rid = await _request(api, stage="awaiting_approval")
    api.gateway.snapshots[str(rid)] = _snapshot(rid)
    r = await api.client.get(f"/v1/requests/{rid}", headers=api.auth())
    assert r.status_code == 200
    body = r.json()
    assert body["source"] == "workflow"
    assert body["live"]["pending"][0]["kind"] == "approval"
    assert body["live"]["schedule"]["start"].startswith("2026-03-03T15:00")
    assert body["request"]["portfolio"] == "example-portfolio"

    api.gateway.snapshots[str(rid)] = CapabilityUnavailable("workflows", "not configured")
    body = (await api.client.get(f"/v1/requests/{rid}", headers=api.auth())).json()
    assert (body["source"], body["live"], body["live_unavailable_reason"]) == (
        "projection",
        None,
        "capability_unavailable",
    )
    api.gateway.snapshots[str(rid)] = ProviderError("temporal", "deadline", retryable=True)
    body = (await api.client.get(f"/v1/requests/{rid}", headers=api.auth())).json()
    assert body["source"] == "projection"

    # Terminal requests are served from the projection without asking the workflow.
    done = await _request(api, stage="closed")
    calls = api.gateway.snapshot_calls
    body = (await api.client.get(f"/v1/requests/{done}", headers=api.auth())).json()
    assert body["source"] == "projection"
    assert body["live_unavailable_reason"] is None
    assert api.gateway.snapshot_calls == calls

    assert (
        await api.client.get(f"/v1/requests/{uuid.uuid4()}", headers=api.auth())
    ).status_code == 404
    other = await _request(api, portfolio=api.other_portfolio)
    scoped = api.auth(portfolios=["example-portfolio"])
    r = await api.client.get(f"/v1/requests/{other}", headers=scoped)
    assert r.status_code == 404
    assert r.json()["code"] == "not_found"


async def test_timeline_and_decisions(api: Api) -> None:
    rid = await _request(api)
    async with api.db.acquire() as conn:
        await conn.execute(
            "INSERT INTO request_timeline (request_id, entry_id, at, kind, actor, summary, data) "
            "VALUES ($1, 'e1', $2, 'reported', $3, 'Reported by tenant', $4)",
            rid,
            T0,
            {"kind": "tenant", "id": "p1"},
            {"channel": "voice"},
        )
        await conn.execute(
            "INSERT INTO decisions (id, request_id, command_id, kind, outcome, actor_kind, "
            "actor_id, actor_name, actor_roles, reason, amount_cents, decided_at) "
            "VALUES ($1, $2, 'cmd-1', 'approval', 'approved', 'operator', 'u1', 'Pat', "
            "'{approver}', 'ok', 12000, $3)",
            uuid.uuid4(),
            rid,
            T0,
        )
    timeline = (await api.client.get(f"/v1/requests/{rid}/timeline", headers=api.auth())).json()
    assert timeline == [
        {
            "entry_id": "e1",
            "at": "2026-03-02T15:00:00Z",
            "kind": "reported",
            "actor": {"kind": "tenant", "id": "p1"},
            "summary": "Reported by tenant",
            "data": {"channel": "voice"},
        }
    ]
    decisions = (await api.client.get(f"/v1/requests/{rid}/decisions", headers=api.auth())).json()
    assert decisions[0]["actor_roles"] == ["approver"]
    assert decisions[0]["amount_cents"] == 12000
    missing = uuid.uuid4()
    assert (
        await api.client.get(f"/v1/requests/{missing}/timeline", headers=api.auth())
    ).status_code == 404


async def test_conversation_events_and_active_calls(api: Api) -> None:
    conv = uuid.uuid4()
    call = uuid.uuid4()
    async with api.db.acquire() as conn:
        await conn.execute(
            "INSERT INTO conversations (id, portfolio_id, origin_address, last_seq) "
            "VALUES ($1, $2, '+15555550100', 3)",
            conv,
            api.seeded.portfolio_id,
        )
        for seq in (1, 2, 3):
            await conn.execute(
                "INSERT INTO conversation_events (conversation_id, seq, event_id, kind, channel, "
                "actor, payload, occurred_at) VALUES ($1, $2, $3, 'message_in', 'sms', $4, $5, $6)",
                conv,
                seq,
                uuid.uuid4(),
                {"kind": "tenant"},
                {"text": f"m{seq}"},
                T0 + timedelta(seconds=seq),
            )
        await conn.execute(
            "INSERT INTO call_sessions (id, portfolio_id, conversation_id, carrier, "
            "carrier_call_id, from_address, to_address) "
            "VALUES ($1, $2, $3, 'twilio', 'CA1', '+15555550100', '+15555550198')",
            call,
            api.seeded.portfolio_id,
            conv,
        )
        await conn.execute(
            "INSERT INTO call_sessions (id, portfolio_id, carrier, carrier_call_id, ended_at) "
            "VALUES ($1, $2, 'twilio', 'CA2', now())",
            uuid.uuid4(),
            api.seeded.portfolio_id,
        )
    url = f"/v1/conversations/{conv}/events"
    page = (await api.client.get(url, params={"limit": 2}, headers=api.auth())).json()
    assert [e["seq"] for e in page["items"]] == [1, 2]
    page = (
        await api.client.get(url, params={"after_seq": page["next_after_seq"]}, headers=api.auth())
    ).json()
    assert [e["payload"]["text"] for e in page["items"]] == ["m3"]
    assert page["next_after_seq"] == 3
    empty = (await api.client.get(url, params={"after_seq": 3}, headers=api.auth())).json()
    assert empty == {"items": [], "next_after_seq": 3}
    scoped = api.auth(portfolios=["other-portfolio"])
    assert (await api.client.get(url, headers=scoped)).status_code == 404

    calls = (await api.client.get("/v1/calls/active", headers=api.auth())).json()
    assert [(c["carrier_call_id"], c["conversation_id"]) for c in calls] == [("CA1", str(conv))]
    assert (await api.client.get("/v1/calls/active", headers=scoped)).json() == []


async def test_handoffs_list_conversations_waiting_for_staff(api: Api) -> None:
    """Holding replies and callback requests are findable without opening a transcript:
    newest first, paginated, within the window, and only in the caller's portfolios."""
    now = datetime.now(UTC)
    conv = uuid.uuid4()
    async with api.db.acquire() as conn:
        await conn.execute(
            "INSERT INTO conversations (id, portfolio_id, origin_address, last_seq) "
            "VALUES ($1, $2, '+15555550177', 4)",
            conv,
            api.seeded.portfolio_id,
        )
        rows = [
            (1, "message.received", {"body": "fridge"}, now - timedelta(minutes=30)),
            (2, "handoff.requested", {"reason": "text responder: provider_error"},
             now - timedelta(minutes=29)),
            (3, "handoff.requested", {"reason": "callback_requested"}, now - timedelta(minutes=5)),
            (4, "handoff.requested", {"reason": "callback_requested"}, now - timedelta(days=10)),
        ]  # fmt: skip
        for seq, kind, payload, at in rows:
            await conn.execute(
                "INSERT INTO conversation_events (conversation_id, seq, event_id, kind, channel, "
                "actor, payload, occurred_at) VALUES ($1, $2, $3, $4, 'system', $5, $6, $7)",
                conv,
                seq,
                uuid.uuid4(),
                kind,
                {"kind": "system"},
                {"kind": kind, **payload},
                at,
            )
    first = (await api.client.get("/v1/handoffs", params={"limit": 1}, headers=api.auth())).json()
    assert [h["reason"] for h in first["items"]] == ["callback_requested"]
    assert first["items"][0]["conversation_id"] == str(conv)
    assert first["items"][0]["origin_address"] == "+15555550177"
    rest = (
        await api.client.get(
            "/v1/handoffs", params={"cursor": first["next_cursor"]}, headers=api.auth()
        )
    ).json()
    # The ten-day-old handoff is outside the default window.
    assert [h["reason"] for h in rest["items"]] == ["text responder: provider_error"]
    assert rest["next_cursor"] is None
    wide = (
        await api.client.get("/v1/handoffs", params={"since_hours": 24 * 30}, headers=api.auth())
    ).json()
    assert len(wide["items"]) == 3
    scoped = api.auth(portfolios=["other-portfolio"])
    assert (await api.client.get("/v1/handoffs", headers=scoped)).json()["items"] == []


# --- commands -----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("path", "body", "allowed", "denied", "gateway_call"),
    [
        ("approval", {"approved": True, "approved_amount_cents": 15000}, ["approver"], ["operator"],
         "decide_approval"),
        ("approval", {"approved": False, "reason": "too costly"}, ["admin"], ["viewer"],
         "decide_approval"),
        ("emergency-ack", {"note": "on my way"}, ["on_call"], ["approver"],
         "acknowledge_emergency"),
        ("emergency-ack", {}, ["operator"], ["viewer"], "acknowledge_emergency"),
        ("cancel", {"reason": "duplicate", "notify_tenant": False}, ["operator"], ["approver"],
         "cancel"),
        ("reschedule", {"reason": "tenant asked"}, ["operator"], ["on_call"], "reschedule"),
        ("assign-vendor",
         {"vendor_ref": "pms:vendor:2001", "quote_cents": 9000,
          "window": {"start": "2026-03-03T15:00:00Z", "end": "2026-03-03T17:00:00Z"}},
         ["operator"], ["admin"], "assign_vendor"),
    ],
)  # fmt: skip
async def test_command_roles_idempotency_and_audit(
    api: Api,
    path: str,
    body: dict[str, object],
    allowed: list[str],
    denied: list[str],
    gateway_call: str,
) -> None:
    rid = await _request(api)
    url = f"/v1/requests/{rid}/{path}"
    headers = {**api.auth(*allowed, sub="actor-1"), "Idempotency-Key": "k-1"}

    r = await api.client.post(url, json=body, headers={**api.auth(*denied), "Idempotency-Key": "x"})
    assert r.status_code == 403
    assert api.gateway.commands == []

    missing_key = {k: v for k, v in headers.items() if k != "Idempotency-Key"}
    r = await api.client.post(url, json=body, headers=missing_key)
    assert r.status_code == 400
    assert r.json()["details"]["fields"] == {"Idempotency-Key": "required"}

    first = await api.client.post(url, json=body, headers=headers)
    assert first.status_code == 200, first.text
    assert first.json()["accepted"] is True
    command_id = first.json()["command_id"]
    replay = await api.client.post(url, json=body, headers=headers)
    assert replay.status_code == 200
    assert replay.json() == first.json()
    assert replay.headers["idempotent-replayed"] == "true"
    assert len(api.gateway.commands) == 1
    name, target, cmd = api.gateway.commands[0]
    assert (name, target, cmd.command_id) == (gateway_call, str(rid), command_id)
    assert cmd.actor.id == "actor-1"

    # Same key, different body: refused, nothing applied.
    field = {"emergency-ack": "note", "assign-vendor": "quote_cents"}.get(path, "reason")
    changed = {**body, field: 1 if field == "quote_cents" else "something else entirely"}
    r = await api.client.post(url, json=changed, headers=headers)
    assert r.status_code == 409
    assert r.json()["code"] == "idempotency_conflict"
    assert len(api.gateway.commands) == 1

    rows = await api.audit(path.replace("-", "_"))
    assert len(rows) == 1
    row = rows[0]
    assert (row["actor_kind"], row["actor_id"], row["target_kind"], row["target_id"]) == (
        "on_call" if allowed == ["on_call"] else "operator",
        "actor-1",
        "maintenance_request",
        str(rid),
    )
    assert row["portfolio_id"] == api.seeded.portfolio_id
    assert row["details"]["command_id"] == command_id
    assert row["details"]["idempotency_key"] == "k-1"
    assert row["details"]["outcome"] == "ok"
    assert row["details"]["actor_roles"] == sorted(allowed)


async def test_rejected_command_is_409_and_replayed(api: Api) -> None:
    rid = await _request(api)
    api.gateway.next_result = CommandResult(False, "scheduling", "no approval is pending")
    headers = {**api.auth("approver"), "Idempotency-Key": "r-1"}
    url = f"/v1/requests/{rid}/approval"
    r = await api.client.post(url, json={"approved": True}, headers=headers)
    assert r.status_code == 409
    assert r.json()["code"] == "command_rejected"
    assert r.json()["details"]["stage"] == "scheduling"
    again = await api.client.post(url, json={"approved": True}, headers=headers)
    assert (again.status_code, again.json()) == (409, r.json())
    assert len(api.gateway.commands) == 1
    (row,) = await api.audit("approval")
    assert row["details"]["outcome"] == "rejected"


async def test_failed_command_releases_key_for_retry(api: Api) -> None:
    rid = await _request(api)
    api.gateway.fail_next = CapabilityUnavailable("workflows", "Temporal is unreachable")
    headers = {**api.auth("operator"), "Idempotency-Key": "f-1"}
    url = f"/v1/requests/{rid}/cancel"
    r = await api.client.post(url, json={"reason": "dup"}, headers=headers)
    assert r.status_code == 503
    assert r.json()["code"] == "capability_unavailable"
    assert r.json()["details"]["capability"] == "workflows"
    # The retry with the same key runs again (same command id) and succeeds.
    r = await api.client.post(url, json={"reason": "dup"}, headers=headers)
    assert r.status_code == 200
    first_id, second_id = (c[2].command_id for c in api.gateway.commands)
    assert first_id == second_id
    outcomes = [row["details"]["outcome"] for row in await api.audit("cancel")]
    assert outcomes == ["error", "ok"]


async def test_commands_respect_portfolio_scope_and_existence(api: Api) -> None:
    other = await _request(api, portfolio=api.other_portfolio)
    headers = {**api.auth("operator", portfolios=["example-portfolio"]), "Idempotency-Key": "s"}
    r = await api.client.post(f"/v1/requests/{other}/cancel", json={"reason": "x"}, headers=headers)
    assert r.status_code == 404
    r = await api.client.post(
        f"/v1/requests/{uuid.uuid4()}/cancel", json={"reason": "x"}, headers=headers
    )
    assert r.status_code == 404
    assert api.gateway.commands == []
    assert await api.audit() == []


async def test_command_body_validation(api: Api) -> None:
    rid = await _request(api)
    headers = {**api.auth("operator"), "Idempotency-Key": "v"}
    url = f"/v1/requests/{rid}/assign-vendor"
    bad_window = {
        "vendor_ref": "pms:vendor:2001",
        "window": {"start": "2026-03-03T17:00:00Z", "end": "2026-03-03T15:00:00Z"},
    }
    bodies = [
        {"vendor_ref": "nope"},
        bad_window,
        {"vendor_ref": "pms:vendor:1", "quote_cents": -1},
        {"vendor_ref": "pms:vendor:1", "unexpected": 1},
    ]
    for body in bodies:
        r = await api.client.post(url, json=body, headers=headers)
        assert r.status_code == 400, body
        assert r.json()["code"] == "invalid_input"
    r = await api.client.post(
        url, json={"vendor_ref": "pms:vendor:2001"}, headers={**headers, "Idempotency-Key": "a b"}
    )
    assert r.status_code == 400
    assert api.gateway.commands == []


async def test_same_key_on_different_requests_are_distinct_commands(api: Api) -> None:
    a, b = await _request(api), await _request(api)
    headers = {**api.auth("operator"), "Idempotency-Key": "shared"}
    for rid in (a, b):
        r = await api.client.post(
            f"/v1/requests/{rid}/reschedule", json={"reason": "r"}, headers=headers
        )
        assert r.status_code == 200
    ids = {c[2].command_id for c in api.gateway.commands}
    assert len(ids) == 2


# --- policy -------------------------------------------------------------------------------------


async def test_policy_publish_activate_and_list(api: Api) -> None:
    text = EXAMPLE_POLICY.read_text(encoding="utf-8")
    changed = text.replace("max_amount_cents: 250000", "max_amount_cents: 260000", 1)
    assert changed != text
    url = "/v1/portfolios/example-portfolio/policies"
    admin = {**api.auth("admin", sub="admin-1"), "Content-Type": "application/yaml"}

    r = await api.client.post(url, content=changed, headers={**admin, "Idempotency-Key": "p1"})
    assert r.status_code == 201, r.text
    assert r.json()["version"] == 2
    assert r.json()["is_active"] is False
    assert r.json()["published_by"] == "oidc:admin-1"
    replay = await api.client.post(url, content=changed, headers={**admin, "Idempotency-Key": "p1"})
    assert replay.status_code == 201
    assert replay.headers["idempotent-replayed"] == "true"
    # Publishing identical text under a new key is not a new version.
    again = await api.client.post(url, content=changed, headers={**admin, "Idempotency-Key": "p2"})
    assert again.status_code == 200
    assert again.json()["created"] is False

    r = await api.client.post(f"{url}/2/activate", headers={**admin, "Idempotency-Key": "a1"})
    assert r.status_code == 200, r.text
    assert r.json()["is_active"] is True
    assert r.json()["activated_by"] == "oidc:admin-1"
    listing = (await api.client.get(url, headers=api.auth())).json()
    assert [(v["version"], v["is_active"]) for v in listing] == [(2, True), (1, False)]
    assert api.state.rt().policies is not None

    r = await api.client.post(f"{url}/9/activate", headers={**admin, "Idempotency-Key": "a2"})
    assert r.status_code == 404
    actions = [(row["action"], row["details"]["outcome"]) for row in await api.audit()]
    assert actions == [
        ("policy_publish", "ok"),
        ("policy_publish", "ok"),
        ("policy_activate", "ok"),
        ("policy_activate", "error"),
    ]


async def test_policy_publish_rejections(api: Api) -> None:
    url = "/v1/portfolios/example-portfolio/policies"
    admin = {**api.auth("admin"), "Idempotency-Key": "p"}
    r = await api.client.post(
        url, content="x", headers={**api.auth("operator"), "Content-Type": "application/yaml",
                                   "Idempotency-Key": "p"}
    )  # fmt: skip
    assert r.status_code == 403
    r = await api.client.post(url, json={"a": 1}, headers=admin)
    assert r.status_code == 415
    assert r.json()["code"] == "unsupported_media_type"
    big = "a: " + "x" * (300 * 1024)
    r = await api.client.post(
        url, content=big, headers={**admin, "Content-Type": "application/yaml"}
    )
    assert r.status_code == 413
    invalid = "apiVersion: relay.policy/v1\nmetadata: {portfolio: example-portfolio}\n"
    r = await api.client.post(
        url, content=invalid, headers={**admin, "Content-Type": "application/yaml",
                                       "Idempotency-Key": "inv"}
    )  # fmt: skip
    assert r.status_code == 422
    assert r.json()["code"] == "policy_invalid"
    assert r.json()["details"]["violations"]
    wrong = EXAMPLE_POLICY.read_text(encoding="utf-8")
    r = await api.client.post(
        "/v1/portfolios/other-portfolio/policies", content=wrong,
        headers={**admin, "Content-Type": "application/yaml", "Idempotency-Key": "w"},
    )  # fmt: skip
    assert r.status_code == 422
    r = await api.client.post(
        "/v1/portfolios/Bad Slug/policies", content=wrong,
        headers={**admin, "Content-Type": "application/yaml"},
    )  # fmt: skip
    assert r.status_code == 400


async def test_policy_above_the_default_body_limit_can_be_published(api: Api) -> None:
    # Policy documents have their own limit (256 KiB), above the 64 KiB application default.
    text = EXAMPLE_POLICY.read_text(encoding="utf-8")
    padded = text + "\n" + "# padding\n" * (100 * 1024 // 10)
    assert len(padded.encode()) > 64 * 1024
    r = await api.client.post(
        "/v1/portfolios/example-portfolio/policies", content=padded,
        headers={**api.auth("admin"), "Content-Type": "application/yaml",
                 "Idempotency-Key": "big"},
    )  # fmt: skip
    # Comments do not change the canonical document, so this is the already-published version.
    assert r.status_code in (200, 201), r.text


async def test_unknown_routes_and_methods_use_error_envelope(api: Api) -> None:
    r = await api.client.get("/v1/nope", headers=api.auth())
    assert r.status_code == 404
    assert set(r.json()) == {"code", "message", "details"}
    r = await api.client.delete("/v1/requests", headers=api.auth())
    assert r.status_code == 405


async def test_gateway_not_found_on_snapshot_falls_back(api: Api) -> None:
    rid = await _request(api)
    api.gateway.snapshots[str(rid)] = NotFound("workflow gone")
    body = (await api.client.get(f"/v1/requests/{rid}", headers=api.auth())).json()
    assert body["live_unavailable_reason"] == "not_found"
