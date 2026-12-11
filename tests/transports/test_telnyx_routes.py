"""Telnyx Call Control webhook and media-stream WebSocket through the real router.

The test plays Telnyx: webhooks and stream handshakes are signed with a generated Ed25519
key exactly as Telnyx documents (``{timestamp}|{body}`` / ``{timestamp}|{stream_url}``), and
the answer/speak/hangup/reject requests Relay makes are captured with ``httpx.MockTransport``.
"""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import parse_qsl, urlsplit

import httpx
import pytest

from relay.domain.ids import derive_key
from relay.observability import names
from relay.realtime.audio import MULAW_8K, AudioFrame
from relay.realtime.contracts import CallAdmission, CarrierCallEnded
from relay.realtime.protocols import (
    InboundAudio,
    MediaTransport,
    StopReason,
    StreamStarted,
    StreamStopped,
    TransportEvent,
)
from relay.realtime.transports import routes
from relay.realtime.transports.admission import TELNYX_REJECT_STATE, telnyx_stream_url
from relay.realtime.transports.routes import telnyx_voice_router
from tests.transports.fixtures import (
    TELNYX_CALL_CONTROL_ID,
    TelnyxSigner,
    tagged_frame,
    telnyx_call_initiated,
    telnyx_connected,
    telnyx_media,
    telnyx_start,
    telnyx_stop,
    telnyx_webhook,
)
from tests.transports.hosts import (
    PUBLIC_BASE_URL,
    TELNYX_API_KEY,
    CarrierApi,
    RecordingHandler,
    client_for,
    refused_close_code,
    settings,
)

NOW = 1_800_000_000.0
TIMESTAMP = str(int(NOW))
ANSWER_URL = f"https://api.telnyx.com/v2/calls/{TELNYX_CALL_CONTROL_ID}/actions/answer"


class Rejections:
    def __init__(self) -> None:
        self.attrs: list[dict[str, Any]] = []

    def __call__(self, name: str) -> Rejections:
        assert name == names.M_WEBHOOK_REJECTED
        return self

    def add(self, amount: int, attributes: dict[str, Any] | None = None) -> None:
        self.attrs.append(dict(attributes or {}))


@pytest.fixture
def rejections(monkeypatch: pytest.MonkeyPatch) -> Rejections:
    recorder = Rejections()
    monkeypatch.setattr(routes, "counter", recorder)
    return recorder


@pytest.fixture
def signer() -> TelnyxSigner:
    return TelnyxSigner()


def _router(
    handler: RecordingHandler, signer: TelnyxSigner, api: CarrierApi, **overrides: Any
) -> Any:
    return client_for(
        telnyx_voice_router(
            handler,
            settings(telnyx_public_key=signer.public_b64, **overrides),
            http_client=api.client(),
            clock=lambda: NOW,
        )
    )


def _deliver(
    client: Any, signer: TelnyxSigner, body: bytes, timestamp: str = TIMESTAMP
) -> httpx.Response:
    headers = {"content-type": "application/json", **signer.headers(body, timestamp)}
    response: httpx.Response = client.post("/voice/telnyx/webhook", content=body, headers=headers)
    return response


# --- webhook -> Call Control ----------------------------------------------------------------


def test_incoming_call_is_answered_with_stream_settings(signer: TelnyxSigner) -> None:
    handler = RecordingHandler(
        admission=CallAdmission(True, {"session": "cs 1", "portfolio": "p&1"})
    )
    api = CarrierApi()
    client = _router(handler, signer, api)
    response = _deliver(client, signer, telnyx_webhook("call.initiated", telnyx_call_initiated()))
    assert response.status_code == 200
    assert response.json() == {"status": "accepted"}

    [incoming] = handler.incoming
    assert (incoming.carrier, incoming.call_id, incoming.from_number, incoming.to_number) == (
        "telnyx",
        TELNYX_CALL_CONTROL_ID,
        "+15550100001",
        "+15550100002",
    )
    [request] = api.requests
    assert str(request.url) == ANSWER_URL
    assert request.headers["authorization"] == f"Bearer {TELNYX_API_KEY}"
    body = json.loads(request.content)
    assert body == {
        "stream_url": body["stream_url"],
        "stream_track": "inbound_track",
        "stream_codec": "PCMU",
        "stream_bidirectional_mode": "rtp",
        "stream_bidirectional_codec": "PCMU",
        "enable_reconnect": False,
        "command_id": derive_key("telnyx.answer", TELNYX_CALL_CONTROL_ID),
    }
    url = urlsplit(body["stream_url"])
    assert (url.scheme, url.netloc, url.path) == (
        "wss",
        "relay.example.test",
        "/voice/telnyx/stream",
    )
    assert dict(parse_qsl(url.query)) == {"session": "cs 1", "portfolio": "p&1"}


def test_command_id_is_stable_across_retries_and_replicas(signer: TelnyxSigner) -> None:
    body = telnyx_webhook("call.initiated", telnyx_call_initiated(), event_id="evt-1")
    first_api, second_api = CarrierApi(), CarrierApi()
    replica_a = _router(RecordingHandler(), signer, first_api)
    replica_b = _router(RecordingHandler(), signer, second_api)
    assert _deliver(replica_a, signer, body).json() == {"status": "accepted"}
    # The same delivery retried to the same replica is absorbed...
    assert _deliver(replica_a, signer, body).json() == {"status": "duplicate"}
    assert len(first_api.requests) == 1
    # ...and on another replica it produces the identical command, which Telnyx de-duplicates.
    assert _deliver(replica_b, signer, body).json() == {"status": "accepted"}
    assert first_api.json_bodies() == second_api.json_bodies()
    retried = telnyx_webhook("call.initiated", telnyx_call_initiated(), event_id="evt-2")
    _deliver(replica_a, signer, retried)
    commands = {b["command_id"] for b in first_api.json_bodies()}
    assert commands == {derive_key("telnyx.answer", TELNYX_CALL_CONTROL_ID)}


def test_rejection_with_message_speaks_then_hangs_up(signer: TelnyxSigner) -> None:
    handler = RecordingHandler(admission=CallAdmission(False, reject_message="Not in service."))
    api = CarrierApi()
    client = _router(handler, signer, api)
    _deliver(client, signer, telnyx_webhook("call.initiated", telnyx_call_initiated()))
    answer, speak = api.requests
    assert answer.url.path.endswith("/actions/answer")
    assert json.loads(answer.content) == {
        "command_id": derive_key("telnyx.answer", TELNYX_CALL_CONTROL_ID)
    }
    assert speak.url.path.endswith("/actions/speak")
    speak_body = json.loads(speak.content)
    assert speak_body["payload"] == "Not in service."
    assert speak_body["client_state"] == TELNYX_REJECT_STATE
    assert speak_body["voice"]

    ended = telnyx_webhook(
        "call.speak.ended",
        {
            "call_control_id": TELNYX_CALL_CONTROL_ID,
            "client_state": TELNYX_REJECT_STATE,
            "status": "completed",
        },
        event_id="evt-speak-ended",
    )
    assert _deliver(client, signer, ended).status_code == 200
    hangup = api.requests[-1]
    assert hangup.url.path.endswith("/actions/hangup")
    assert json.loads(hangup.content) == {
        "command_id": derive_key("telnyx.hangup", TELNYX_CALL_CONTROL_ID)
    }

    other_speech = telnyx_webhook(
        "call.speak.ended",
        {
            "call_control_id": TELNYX_CALL_CONTROL_ID,
            "client_state": "b3RoZXI=",
            "status": "completed",
        },
        event_id="evt-other",
    )
    _deliver(client, signer, other_speech)
    assert len(api.requests) == 3


def test_rejection_without_message_rejects(signer: TelnyxSigner) -> None:
    handler = RecordingHandler(admission=CallAdmission(False))
    api = CarrierApi()
    _deliver(
        _router(handler, signer, api),
        signer,
        telnyx_webhook("call.initiated", telnyx_call_initiated()),
    )
    [reject] = api.requests
    assert reject.url.path.endswith("/actions/reject")
    assert json.loads(reject.content) == {
        "cause": "CALL_REJECTED",
        "command_id": derive_key("telnyx.reject", TELNYX_CALL_CONTROL_ID),
    }


def test_failed_answer_rejects_the_ringing_call(signer: TelnyxSigner) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/answer"):
            return httpx.Response(
                422, json={"errors": [{"code": "90046", "title": "stream failed"}]}
            )
        return httpx.Response(200, json={"data": {"result": "ok"}})

    api = CarrierApi(respond)
    _deliver(
        _router(RecordingHandler(), signer, api),
        signer,
        telnyx_webhook("call.initiated", telnyx_call_initiated()),
    )
    assert [r.url.path.rsplit("/", 1)[-1] for r in api.requests] == ["answer", "reject"]
    assert json.loads(api.requests[1].content)["cause"] == "TEMPORARILY_UNAVAILABLE"


def test_answer_retries_server_errors_with_the_same_command_id(signer: TelnyxSigner) -> None:
    statuses = iter([503, 200])
    api = CarrierApi(lambda _: httpx.Response(next(statuses), json={}))
    _deliver(
        _router(RecordingHandler(), signer, api),
        signer,
        telnyx_webhook("call.initiated", telnyx_call_initiated()),
    )
    bodies = api.json_bodies()
    assert len(bodies) == 2
    assert bodies[0] == bodies[1]


@pytest.mark.parametrize(
    ("event_type", "payload"),
    [
        ("call.answered", {"call_control_id": TELNYX_CALL_CONTROL_ID}),
        ("streaming.started", {"call_control_id": TELNYX_CALL_CONTROL_ID}),
        ("call.hangup", {"call_control_id": TELNYX_CALL_CONTROL_ID}),
        ("call.initiated", telnyx_call_initiated(direction="outgoing")),
        ("some.future.event", {}),
    ],
)
def test_other_events_are_acknowledged_and_ignored(
    event_type: str, payload: dict[str, Any], signer: TelnyxSigner
) -> None:
    handler, api = RecordingHandler(), CarrierApi()
    response = _deliver(_router(handler, signer, api), signer, telnyx_webhook(event_type, payload))
    assert response.status_code == 200
    assert response.json() == {"status": "ignored"}
    assert handler.incoming == []
    assert api.requests == []


def test_invalid_or_stale_signatures_are_rejected(
    signer: TelnyxSigner, rejections: Rejections
) -> None:
    handler, api = RecordingHandler(), CarrierApi()
    client = _router(handler, signer, api)
    body = telnyx_webhook("call.initiated", telnyx_call_initiated())
    other = TelnyxSigner()
    assert _deliver(client, other, body).status_code == 403  # wrong key
    assert _deliver(client, signer, body, timestamp=str(int(NOW) - 301)).status_code == 403  # stale
    headers = {"content-type": "application/json", **signer.headers(body, TIMESTAMP)}
    tampered = body.replace(b"+15550100001", b"+15550109999")
    assert (
        client.post("/voice/telnyx/webhook", content=tampered, headers=headers).status_code == 403
    )
    assert client.post("/voice/telnyx/webhook", content=body).status_code == 403  # unsigned
    assert handler.incoming == []
    assert api.requests == []
    assert len(rejections.attrs) == 4
    assert all(
        a == {names.ATTR_PROVIDER: "telnyx", names.ATTR_CHANNEL: "voice_webhook"}
        for a in rejections.attrs
    )


def test_unconfigured_webhook_is_503(signer: TelnyxSigner) -> None:
    handler, api = RecordingHandler(), CarrierApi()
    body = telnyx_webhook("call.initiated", telnyx_call_initiated())
    no_key = client_for(
        telnyx_voice_router(handler, settings(), http_client=api.client(), clock=lambda: NOW)
    )
    response = _deliver(no_key, signer, body)
    assert response.status_code == 503
    assert response.json()["missing"] == ["RELAY_TELNYX__PUBLIC_KEY"]
    no_api_key = _router(handler, signer, api, telnyx_api_key=None)
    response = _deliver(no_api_key, signer, body)
    assert response.status_code == 503
    assert response.json()["missing"] == ["RELAY_TELNYX__API_KEY"]
    assert handler.incoming == []
    assert api.requests == []


# --- media stream WebSocket -----------------------------------------------------------------


def _stream_path(parameters: dict[str, str]) -> tuple[str, str]:
    """(path+query to connect to, exact stream URL Telnyx was given and signs)."""
    url = telnyx_stream_url(PUBLIC_BASE_URL, parameters)
    split = urlsplit(url)
    return split.path + (f"?{split.query}" if split.query else ""), url


def test_media_stream_end_to_end(signer: TelnyxSigner) -> None:
    async def on_event(transport: MediaTransport, event: TransportEvent) -> None:
        if isinstance(event, StreamStarted):
            await transport.send_audio(AudioFrame(tagged_frame(5), MULAW_8K))
            await transport.send_mark("u1.0")

    handler, api = RecordingHandler(on_event=on_event), CarrierApi()
    client = _router(handler, signer, api)
    path, url = _stream_path({"session": "cs 1", "portfolio": "p&1"})
    with client.websocket_connect(path, headers=signer.headers(url.encode(), TIMESTAMP)) as ws:
        ws.send_text(json.dumps(telnyx_connected()))
        ws.send_text(json.dumps(telnyx_start(seq=1)))
        assert ws.receive_json()["event"] == "media"
        assert ws.receive_json() == {"event": "mark", "mark": {"name": "u1.0"}}
        ws.send_text(json.dumps(telnyx_media(3, tagged_frame(3))))
        ws.send_text(json.dumps(telnyx_media(2, tagged_frame(2))))
        ws.send_text(json.dumps(telnyx_stop(4)))
        assert ws.receive()["type"] == "websocket.close"
    [call] = handler.calls
    assert call.call_id == TELNYX_CALL_CONTROL_ID
    assert dict(call.parameters) == {"session": "cs 1", "portfolio": "p&1"}
    audio = [e.frame.data[0] for e in handler.events if isinstance(e, InboundAudio)]
    assert audio == [2, 3]
    assert handler.events[-1] == StreamStopped(StopReason.CALLER_HANGUP, "carrier sent stop")


def test_media_stream_hangup_via_call_control(signer: TelnyxSigner) -> None:
    async def on_event(transport: MediaTransport, event: TransportEvent) -> None:
        if isinstance(event, StreamStarted):
            await transport.hangup()

    already_ended = CarrierApi(
        lambda _: httpx.Response(
            422, json={"errors": [{"code": "90018", "title": "Call has already ended"}]}
        )
    )
    handler = RecordingHandler(on_event=on_event)
    client = _router(handler, signer, already_ended)
    path, url = _stream_path({})
    with client.websocket_connect(path, headers=signer.headers(url.encode(), TIMESTAMP)) as ws:
        ws.send_text(json.dumps(telnyx_start(seq=1)))
        assert ws.receive()["type"] == "websocket.close"
    [request] = already_ended.requests
    assert request.url.path == f"/v2/calls/{TELNYX_CALL_CONTROL_ID}/actions/hangup"
    assert handler.errors == []
    assert handler.events[-1].reason is StopReason.LOCAL_HANGUP  # type: ignore[union-attr]


def test_stream_handshake_signature_is_enforced(
    signer: TelnyxSigner, rejections: Rejections
) -> None:
    handler, api = RecordingHandler(), CarrierApi()
    client = _router(handler, signer, api)
    path, url = _stream_path({"session": "cs-1"})
    forged_path, _ = _stream_path({"session": "cs-2"})  # parameters changed after signing
    attempts = [
        (path, TelnyxSigner().headers(url.encode(), TIMESTAMP)),
        (forged_path, signer.headers(url.encode(), TIMESTAMP)),
        (path, signer.headers(url.encode(), str(int(NOW) - 600))),
        (path, {}),
    ]
    for target, headers in attempts:
        assert refused_close_code(client, target, headers) == 1008
    assert handler.calls == []
    assert len(rejections.attrs) == len(attempts)


def test_unconfigured_stream_is_refused(signer: TelnyxSigner) -> None:
    handler, api = RecordingHandler(), CarrierApi()
    client = _router(handler, signer, api, public=None)
    headers = signer.headers(b"x", TIMESTAMP)
    assert refused_close_code(client, "/voice/telnyx/stream", headers) == 1011


class RecordingStatusSink:
    def __init__(self) -> None:
        self.ended: list[CarrierCallEnded] = []

    async def on_call_ended(self, event: CarrierCallEnded) -> None:
        self.ended.append(event)


def test_call_hangup_is_reported_once_to_the_status_sink(signer: TelnyxSigner) -> None:
    sink = RecordingStatusSink()
    client = client_for(
        telnyx_voice_router(
            RecordingHandler(),
            settings(telnyx_public_key=signer.public_b64),
            http_client=CarrierApi().client(),
            clock=lambda: NOW,
            status_sink=sink,
        )
    )
    body = telnyx_webhook(
        "call.hangup",
        {"call_control_id": TELNYX_CALL_CONTROL_ID, "hangup_cause": "normal_clearing"},
    )
    assert _deliver(client, signer, body).json() == {"status": "accepted"}
    assert _deliver(client, signer, body).json() == {"status": "duplicate"}
    assert sink.ended == [CarrierCallEnded("telnyx", TELNYX_CALL_CONTROL_ID, "normal_clearing")]
