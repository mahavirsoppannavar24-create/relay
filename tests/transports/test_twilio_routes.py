"""Twilio voice webhook and Media Streams WebSocket through the real router.

The test plays Twilio: it signs requests with the account auth token exactly as Twilio does
(``relay.integrations.signatures.twilio_signature`` reproduces Twilio's documented example)
and speaks the documented Media Streams messages over Starlette's TestClient WebSocket.
"""

from __future__ import annotations

import base64
import json
import re
from typing import Any
from urllib.parse import parse_qs, urlsplit
from xml.etree import ElementTree as ET

import httpx
import pytest

from relay.domain.errors import TransportClosed
from relay.integrations.signatures import twilio_signature
from relay.observability import names
from relay.realtime.audio import MULAW_8K, AudioFrame
from relay.realtime.contracts import CallAdmission, CarrierCallEnded
from relay.realtime.protocols import (
    DtmfReceived,
    InboundAudio,
    MarkAcknowledged,
    MediaTransport,
    StopReason,
    StreamStarted,
    StreamStopped,
    TransportEvent,
)
from relay.realtime.transports import routes
from relay.realtime.transports.admission import (
    DEFAULT_UNAVAILABLE_MESSAGE,
    TWILIO_STREAM_TTL_S,
)
from relay.realtime.transports.routes import twilio_voice_router
from tests.transports.fixtures import (
    FRAME_BYTES,
    TWILIO_ACCOUNT_SID,
    TWILIO_CALL_SID,
    TWILIO_STREAM_SID,
    tagged_frame,
    twilio_connected,
    twilio_dtmf,
    twilio_mark,
    twilio_media,
    twilio_start,
    twilio_stop,
)
from tests.transports.hosts import (
    PUBLIC_BASE_URL,
    TWILIO_AUTH_TOKEN,
    CarrierApi,
    RecordingHandler,
    client_for,
    refused_close_code,
    settings,
)

INBOUND_URL = PUBLIC_BASE_URL + "/voice/twilio/inbound"
STREAM_WSS_URL = "wss://relay.example.test/voice/twilio/stream"
CALL_FORM = {
    "CallSid": TWILIO_CALL_SID,
    "AccountSid": TWILIO_ACCOUNT_SID,
    "From": "+15550100001",
    "To": "+15550100002",
    "CallStatus": "ringing",
    "Direction": "inbound",
}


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


def _post_call(client: Any, form: dict[str, str], signature: str | None) -> httpx.Response:
    headers = {"X-Twilio-Signature": signature} if signature is not None else {}
    response: httpx.Response = client.post("/voice/twilio/inbound", data=form, headers=headers)
    return response


def _xml(response: httpx.Response) -> ET.Element:
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/xml")
    return ET.fromstring(response.content)


# --- voice webhook -> TwiML -----------------------------------------------------------------


def test_admitted_call_gets_connect_stream_with_parameters() -> None:
    handler = RecordingHandler(
        admission=CallAdmission(True, {"call_session_id": "cs-1", "note": "a<b & \"c\" 'd'"})
    )
    client = client_for(twilio_voice_router(handler, settings()))
    response = _post_call(
        client, CALL_FORM, twilio_signature(TWILIO_AUTH_TOKEN, INBOUND_URL, CALL_FORM)
    )
    root = _xml(response)
    assert root.tag == "Response"
    [connect] = list(root)
    assert connect.tag == "Connect"
    [stream] = list(connect)
    assert stream.tag == "Stream"
    assert stream.attrib["url"].startswith(STREAM_WSS_URL + "/")
    assert "?" not in stream.attrib["url"]
    params = {p.attrib["name"]: p.attrib["value"] for p in stream.findall("Parameter")}
    assert params == {"call_session_id": "cs-1", "note": "a<b & \"c\" 'd'"}
    [incoming] = handler.incoming
    assert (incoming.carrier, incoming.call_id, incoming.from_number, incoming.to_number) == (
        "twilio",
        TWILIO_CALL_SID,
        "+15550100001",
        "+15550100002",
    )


def test_rejected_call_gets_say_and_hangup() -> None:
    handler = RecordingHandler(
        admission=CallAdmission(False, reject_message="This number is not in service.")
    )
    client = client_for(twilio_voice_router(handler, settings()))
    root = _xml(
        _post_call(client, CALL_FORM, twilio_signature(TWILIO_AUTH_TOKEN, INBOUND_URL, CALL_FORM))
    )
    assert [child.tag for child in root] == ["Say", "Hangup"]
    assert root[0].text == "This number is not in service."


def test_slow_admission_is_rejected_politely() -> None:
    handler = RecordingHandler(admit_delay_s=1.0)
    client = client_for(twilio_voice_router(handler, settings(), admit_timeout_s=0.05))
    root = _xml(
        _post_call(client, CALL_FORM, twilio_signature(TWILIO_AUTH_TOKEN, INBOUND_URL, CALL_FORM))
    )
    assert [child.tag for child in root] == ["Say", "Hangup"]
    assert root[0].text == DEFAULT_UNAVAILABLE_MESSAGE


def test_invalid_signature_is_403_and_not_admitted(rejections: Rejections) -> None:
    handler = RecordingHandler()
    client = client_for(twilio_voice_router(handler, settings()))
    forged = twilio_signature("some-other-token", INBOUND_URL, CALL_FORM)
    assert _post_call(client, CALL_FORM, forged).status_code == 403
    assert _post_call(client, CALL_FORM, None).status_code == 403
    tampered = {**CALL_FORM, "From": "+15550199999"}
    good_for_original = twilio_signature(TWILIO_AUTH_TOKEN, INBOUND_URL, CALL_FORM)
    assert _post_call(client, tampered, good_for_original).status_code == 403
    assert handler.incoming == []
    assert (
        rejections.attrs
        == [{names.ATTR_PROVIDER: "twilio", names.ATTR_CHANNEL: "voice_webhook"}] * 3
    )


def test_signature_covers_query_string() -> None:
    handler = RecordingHandler()
    client = client_for(twilio_voice_router(handler, settings()))
    sig = twilio_signature(TWILIO_AUTH_TOKEN, INBOUND_URL + "?tenant=a", CALL_FORM)
    ok = client.post(
        "/voice/twilio/inbound?tenant=a", data=CALL_FORM, headers={"X-Twilio-Signature": sig}
    )
    assert ok.status_code == 200
    bad = client.post(
        "/voice/twilio/inbound?tenant=b", data=CALL_FORM, headers={"X-Twilio-Signature": sig}
    )
    assert bad.status_code == 403


@pytest.mark.parametrize(
    "overrides", [{"public": None}, {"twilio_token": None}], ids=["no-public-url", "no-token"]
)
def test_unconfigured_webhook_answers_unavailable(overrides: dict[str, Any]) -> None:
    handler = RecordingHandler()
    client = client_for(twilio_voice_router(handler, settings(**overrides)))
    root = _xml(_post_call(client, CALL_FORM, "irrelevant"))
    assert [child.tag for child in root] == ["Say", "Hangup"]
    assert root[0].text == DEFAULT_UNAVAILABLE_MESSAGE
    assert handler.incoming == []


# --- voice status callback -----------------------------------------------------------------

STATUS_URL = PUBLIC_BASE_URL + "/voice/twilio/status"


class RecordingStatusSink:
    def __init__(self, fail: bool = False) -> None:
        self.ended: list[CarrierCallEnded] = []
        self.fail = fail

    async def on_call_ended(self, event: CarrierCallEnded) -> None:
        if self.fail:
            raise RuntimeError("database down")
        self.ended.append(event)


def _post_status(client: Any, status: str, token: str = TWILIO_AUTH_TOKEN) -> httpx.Response:
    form = {**CALL_FORM, "CallStatus": status, "CallDuration": "0"}
    headers = {"X-Twilio-Signature": twilio_signature(token, STATUS_URL, form)}
    response: httpx.Response = client.post("/voice/twilio/status", data=form, headers=headers)
    return response


def test_final_call_status_reaches_the_sink(rejections: Rejections) -> None:
    sink = RecordingStatusSink()
    client = client_for(twilio_voice_router(RecordingHandler(), settings(), status_sink=sink))
    assert _post_status(client, "in-progress").status_code == 204
    assert _post_status(client, "no-answer").status_code == 204
    assert sink.ended == [CarrierCallEnded("twilio", TWILIO_CALL_SID, "no-answer")]
    assert _post_status(client, "completed", token="wrong-token").status_code == 403
    assert len(sink.ended) == 1
    assert rejections.attrs == [
        {names.ATTR_PROVIDER: "twilio", names.ATTR_CHANNEL: "voice_webhook"}
    ]


def test_status_sink_failure_is_not_acknowledged() -> None:
    client = client_for(
        twilio_voice_router(RecordingHandler(), settings(), status_sink=RecordingStatusSink(True))
    )
    assert _post_status(client, "completed").status_code == 503


# --- media stream WebSocket -----------------------------------------------------------------

NOW = 1_800_000_000.0


class Clock:
    """Wall clock the router uses for Stream URL expiry."""

    def __init__(self, now: float = NOW) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def _router(
    handler: RecordingHandler,
    *,
    api: CarrierApi | None = None,
    clock: Clock | None = None,
) -> Any:
    return twilio_voice_router(
        handler,
        settings(),
        http_client=api.client() if api is not None else None,
        clock=clock or Clock(),
    )


def _admit_stream(client: Any, call_sid: str = TWILIO_CALL_SID) -> str:
    """Admit a call through the signed voice webhook, as Twilio would; return the Stream URL
    Relay issued for it."""
    form = {**CALL_FORM, "CallSid": call_sid}
    root = _xml(_post_call(client, form, twilio_signature(TWILIO_AUTH_TOKEN, INBOUND_URL, form)))
    stream = root.find("./Connect/Stream")
    assert stream is not None
    url: str = stream.attrib["url"]
    return url


def _path(url: str) -> str:
    return urlsplit(url).path


def _ws_headers(url: str, token: str = TWILIO_AUTH_TOKEN) -> dict[str, str]:
    return {"X-Twilio-Signature": twilio_signature(token, url)}


def _start(handler: RecordingHandler, **kwargs: Any) -> dict[str, Any]:
    """The ``start`` Twilio sends for the admitted call: its customParameters are exactly the
    ``<Parameter>`` values from the TwiML."""
    return twilio_start(custom=dict(handler.admission.stream_parameters), **kwargs)


def test_each_admitted_call_gets_its_own_stream_url() -> None:
    clock = Clock()
    client = client_for(_router(RecordingHandler(), clock=clock))
    first = _admit_stream(client, TWILIO_CALL_SID)
    other_call = _admit_stream(client, "CA" + "3" * 32)
    clock.now += 1
    same_call_later = _admit_stream(client, TWILIO_CALL_SID)
    for url in (first, other_call, same_call_later):
        assert re.fullmatch(re.escape(STREAM_WSS_URL) + r"/[0-9]+\.[A-Za-z0-9_-]{43}", url)
    assert len({first, other_call, same_call_later}) == 3
    # Hence the handshake signature is no longer one constant for the whole account.
    assert twilio_signature(TWILIO_AUTH_TOKEN, first) != twilio_signature(
        TWILIO_AUTH_TOKEN, other_call
    )


def test_media_stream_end_to_end() -> None:
    sent_after_stop: list[Exception] = []

    async def on_event(transport: MediaTransport, event: TransportEvent) -> None:
        if isinstance(event, StreamStarted):
            # 60 ms of audio becomes three 20 ms media messages, then the mark.
            await transport.send_audio(AudioFrame(tagged_frame(7, FRAME_BYTES * 3), MULAW_8K))
            await transport.send_mark("u1.0")
        elif isinstance(event, DtmfReceived):
            await transport.clear()
        elif isinstance(event, StreamStopped):
            try:
                await transport.send_mark("after-stop")
            except TransportClosed as exc:
                sent_after_stop.append(exc)

    handler = RecordingHandler(
        admission=CallAdmission(True, {"call_session_id": "cs-1"}), on_event=on_event
    )
    client = client_for(_router(handler))
    url = _admit_stream(client)
    with client.websocket_connect(_path(url), headers=_ws_headers(url)) as ws:
        ws.send_text(json.dumps(twilio_connected()))
        ws.send_text(json.dumps(_start(handler)))
        outbound = [ws.receive_json() for _ in range(4)]
        assert [m["event"] for m in outbound] == ["media", "media", "media", "mark"]
        assert all(m["streamSid"] == TWILIO_STREAM_SID for m in outbound)
        assert all(base64.b64decode(m["media"]["payload"]) == tagged_frame(7) for m in outbound[:3])
        assert outbound[3]["mark"] == {"name": "u1.0"}
        ws.send_text(json.dumps(twilio_media(3, 1, 0, tagged_frame(1))))
        ws.send_text(json.dumps(twilio_mark(4, "u1.0")))  # playback reached the mark
        ws.send_text(json.dumps(twilio_dtmf(5, "1")))
        assert ws.receive_json() == {"event": "clear", "streamSid": TWILIO_STREAM_SID}
        ws.send_text(json.dumps(twilio_stop(6)))
        closing = ws.receive()
        assert closing["type"] == "websocket.close"
        assert closing["code"] == 1000

    [call] = handler.calls
    assert (call.call_id, call.stream_id) == (TWILIO_CALL_SID, TWILIO_STREAM_SID)
    assert dict(call.parameters) == {"call_session_id": "cs-1"}
    kinds = [type(e) for e in handler.events]
    assert kinds == [StreamStarted, InboundAudio, MarkAcknowledged, DtmfReceived, StreamStopped]
    stop = handler.events[-1]
    assert isinstance(stop, StreamStopped)
    assert stop.reason is StopReason.CALLER_HANGUP
    assert len(sent_after_stop) == 1


def test_media_stream_hangup_uses_rest_api() -> None:
    api = CarrierApi()

    async def on_event(transport: MediaTransport, event: TransportEvent) -> None:
        if isinstance(event, DtmfReceived):
            await transport.hangup()
            await transport.hangup()

    handler = RecordingHandler(on_event=on_event)
    client = client_for(_router(handler, api=api))
    url = _admit_stream(client)
    with client.websocket_connect(_path(url), headers=_ws_headers(url)) as ws:
        ws.send_text(json.dumps(twilio_connected()))
        ws.send_text(json.dumps(_start(handler)))
        ws.send_text(json.dumps(twilio_dtmf(3, "#")))
        closing = ws.receive()
        assert closing["type"] == "websocket.close"

    [request] = api.requests
    assert request.method == "POST"
    assert str(request.url) == (
        f"https://api.twilio.com/2010-04-01/Accounts/{TWILIO_ACCOUNT_SID}/Calls/{TWILIO_CALL_SID}.json"
    )
    assert parse_qs(request.content.decode()) == {"Status": ["completed"]}
    expected_auth = base64.b64encode(f"{TWILIO_ACCOUNT_SID}:{TWILIO_AUTH_TOKEN}".encode()).decode()
    assert request.headers["authorization"] == f"Basic {expected_auth}"
    assert handler.events[-1] == StreamStopped(
        StopReason.LOCAL_HANGUP, "socket closed after local hangup"
    )


def test_hangup_treats_call_already_ended_as_done() -> None:
    api = CarrierApi(
        lambda _: httpx.Response(
            400, json={"code": 21220, "message": "Call is not in-progress", "status": 400}
        )
    )

    async def on_event(transport: MediaTransport, event: TransportEvent) -> None:
        if isinstance(event, StreamStarted):
            await transport.hangup()

    handler = RecordingHandler(on_event=on_event)
    client = client_for(_router(handler, api=api))
    url = _admit_stream(client)
    with client.websocket_connect(_path(url), headers=_ws_headers(url)) as ws:
        ws.send_text(json.dumps(twilio_connected()))
        ws.send_text(json.dumps(_start(handler)))
        assert ws.receive()["type"] == "websocket.close"
    assert len(api.requests) == 1
    assert handler.errors == []


def test_handshake_signature_accepts_trailing_slash_and_https_forms() -> None:
    for form in ("wss-trailing-slash", "https"):
        handler = RecordingHandler()
        client = client_for(_router(handler))
        url = _admit_stream(client)
        signed_url = url + "/" if form == "wss-trailing-slash" else PUBLIC_BASE_URL + _path(url)
        with client.websocket_connect(_path(url), headers=_ws_headers(signed_url)) as ws:
            ws.send_text(json.dumps(twilio_connected()))
            ws.send_text(json.dumps(_start(handler)))
            ws.send_text(json.dumps(twilio_stop(2)))
            assert ws.receive()["type"] == "websocket.close"
        assert len(handler.calls) == 1


def test_handshake_with_invalid_signature_is_closed_1008(rejections: Rejections) -> None:
    handler = RecordingHandler()
    client = client_for(_router(handler))
    url = _admit_stream(client)
    other_url = _admit_stream(client, "CA" + "2" * 32)
    for headers in (_ws_headers(url, token="wrong-token"), {}, _ws_headers(other_url)):
        assert refused_close_code(client, _path(url), headers) == 1008
    assert handler.calls == []
    assert (
        rejections.attrs
        == [{names.ATTR_PROVIDER: "twilio", names.ATTR_CHANNEL: "media_stream"}] * 3
    )


def test_fixed_stream_path_no_longer_exists() -> None:
    """The account-wide URL whose signature never changed must not open a stream at all."""
    handler = RecordingHandler()
    client = client_for(_router(handler))
    refused_close_code(client, "/voice/twilio/stream", _ws_headers(STREAM_WSS_URL))
    assert handler.calls == []


@pytest.mark.parametrize(
    "segment",
    ["garbage", "1800000060.short", "1800000060." + "A" * 42 + "!", "x" + "." + "A" * 43],
)
def test_malformed_stream_binding_is_refused_before_accept(
    segment: str, rejections: Rejections
) -> None:
    handler = RecordingHandler()
    client = client_for(_router(handler))
    url = STREAM_WSS_URL + "/" + segment
    assert refused_close_code(client, _path(url), _ws_headers(url)) == 1008
    assert handler.calls == []
    assert rejections.attrs == [{names.ATTR_PROVIDER: "twilio", names.ATTR_CHANNEL: "media_stream"}]


def test_captured_handshake_expires(rejections: Rejections) -> None:
    """A signature observed in a log opens a stream only within the admission window."""
    clock = Clock()
    handler = RecordingHandler()
    client = client_for(_router(handler, clock=clock))
    url = _admit_stream(client)
    clock.now += TWILIO_STREAM_TTL_S + 1
    assert refused_close_code(client, _path(url), _ws_headers(url)) == 1008
    assert handler.calls == []
    assert len(rejections.attrs) == 1


def _refused_after_start(client: Any, url: str, start: dict[str, Any]) -> dict[str, Any]:
    with client.websocket_connect(_path(url), headers=_ws_headers(url)) as ws:
        ws.send_text(json.dumps(twilio_connected()))
        ws.send_text(json.dumps(start))
        closing: dict[str, Any] = ws.receive()
    return closing


BINDING_REFUSED = {"type": "websocket.close", "code": 1008, "reason": "stream_binding_invalid"}


def test_start_naming_another_call_is_closed_without_rest_hangup(rejections: Rejections) -> None:
    """The reported attack: a valid handshake for one call, then a ``start`` naming another
    in-progress call on the account. Relay must not end that call through the REST API."""
    api = CarrierApi()
    handler = RecordingHandler()
    client = client_for(_router(handler, api=api))
    url = _admit_stream(client)
    start = _start(handler)
    start["start"]["callSid"] = "CA" + "9" * 32
    assert _refused_after_start(client, url, start) == BINDING_REFUSED
    assert handler.calls == []
    assert api.requests == []
    assert rejections.attrs == [{names.ATTR_PROVIDER: "twilio", names.ATTR_CHANNEL: "media_stream"}]


@pytest.mark.parametrize(
    "custom",
    [
        {},
        {"portfolio": "p-1"},
        {"call_session_id": "cs-other", "portfolio": "p-1"},
        {"call_session_id": "cs-1", "portfolio": "p-1", "extra": "x"},
    ],
    ids=["none", "session-missing", "session-swapped", "extra-parameter"],
)
def test_start_with_other_parameters_is_closed_without_rest_hangup(
    custom: dict[str, str],
) -> None:
    api = CarrierApi()
    handler = RecordingHandler()
    client = client_for(_router(handler, api=api))
    url = _admit_stream(client)
    assert _refused_after_start(client, url, twilio_start(custom=custom)) == BINDING_REFUSED
    assert handler.calls == []
    assert api.requests == []


def test_stream_url_opens_one_stream() -> None:
    api = CarrierApi()
    handler = RecordingHandler()
    client = client_for(_router(handler, api=api))
    url = _admit_stream(client)
    with client.websocket_connect(_path(url), headers=_ws_headers(url)) as ws:
        ws.send_text(json.dumps(twilio_connected()))
        ws.send_text(json.dumps(_start(handler)))
        ws.send_text(json.dumps(twilio_stop(2)))
        assert ws.receive()["code"] == 1000
    assert _refused_after_start(client, url, _start(handler)) == BINDING_REFUSED
    assert len(handler.calls) == 1
    assert api.requests == []


def test_unsupported_media_format_is_refused() -> None:
    handler = RecordingHandler()
    client = client_for(_router(handler))
    url = _admit_stream(client)
    with client.websocket_connect(_path(url), headers=_ws_headers(url)) as ws:
        ws.send_text(json.dumps(twilio_connected()))
        ws.send_text(json.dumps(_start(handler, encoding="audio/l16")))
        closing = ws.receive()
        assert closing == {
            "type": "websocket.close",
            "code": 1003,
            "reason": "unsupported_media_format",
        }
    assert handler.calls == []


def test_unconfigured_stream_is_refused() -> None:
    handler = RecordingHandler()
    client = client_for(twilio_voice_router(handler, settings(twilio_token=None)))
    url = STREAM_WSS_URL + "/1800000060." + "A" * 43
    assert refused_close_code(client, _path(url), _ws_headers(url)) == 1011
