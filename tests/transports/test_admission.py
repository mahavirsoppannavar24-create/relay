"""TwiML and Telnyx admission artefacts; static MediaTransport conformance."""

from __future__ import annotations

from urllib.parse import parse_qsl, urlsplit
from xml.etree import ElementTree as ET

import pytest
from hypothesis import given
from hypothesis import strategies as st

from relay.domain.errors import InvalidInput
from relay.realtime.protocols import MediaTransport
from relay.realtime.transports.admission import (
    SAY_MAX_CHARS,
    TwilioStreamBinding,
    telnyx_speak_text,
    telnyx_stream_url,
    twiml_connect_stream,
    twiml_say_hangup,
    wss_url,
)
from relay.realtime.transports.errors import StreamBindingInvalid
from relay.realtime.transports.telnyx import TelnyxMediaTransport
from relay.realtime.transports.twilio import TwilioMediaTransport


def as_media_transport(transport: TwilioMediaTransport | TelnyxMediaTransport) -> MediaTransport:
    """Static check: mypy (strict, run over tests/) verifies that both adapters satisfy the
    ``MediaTransport`` protocol structurally; this function would not type-check otherwise."""
    return transport


def test_static_conformance_function_exists() -> None:
    assert as_media_transport.__annotations__["return"] == "MediaTransport"


def _xml_char(c: str) -> bool:
    """XML 1.0 ``Char`` production (control characters are excluded separately)."""
    return c not in ("\ufffe", "\uffff")


xml_chars = st.characters(blacklist_categories=("Cs", "Cc")).filter(_xml_char)
xml_text = st.text(alphabet=xml_chars, min_size=0, max_size=60)


@given(
    params=st.dictionaries(
        st.text(alphabet=xml_chars, min_size=1, max_size=20),
        xml_text,
        max_size=5,
    )
)
def test_connect_stream_round_trips_any_parameters(params: dict[str, str]) -> None:
    document = twiml_connect_stream("wss://relay.example.test/voice/twilio/stream", params)
    root = ET.fromstring(document)
    stream = root.find("./Connect/Stream")
    assert stream is not None
    assert stream.attrib["url"] == "wss://relay.example.test/voice/twilio/stream"
    parsed = {p.attrib["name"]: p.attrib["value"] for p in stream.findall("Parameter")}
    assert parsed == params


@pytest.mark.parametrize(
    ("name", "value"), [("p", "\ufffe"), ("p", "a\x00b"), ("\uffff", "v"), ("p", "\x1b")]
)
def test_connect_stream_rejects_characters_xml_cannot_carry(name: str, value: str) -> None:
    with pytest.raises(InvalidInput):
        twiml_connect_stream("wss://relay.example.test/voice/twilio/stream", {name: value})


def test_say_drops_characters_xml_cannot_carry() -> None:
    root = ET.fromstring(twiml_say_hangup("line\ufffe unavailable\x00"))
    assert [e.text for e in root.findall("Say")] == ["line unavailable"]


@pytest.mark.parametrize(
    "url",
    [
        "wss://relay.example.test/voice/twilio/stream?session=1",
        "wss://relay.example.test/voice/twilio/stream#frag",
        "https://relay.example.test/voice/twilio/stream",
    ],
)
def test_connect_stream_refuses_query_strings_and_non_wss(url: str) -> None:
    with pytest.raises(InvalidInput):
        twiml_connect_stream(url, {})


def test_connect_stream_enforces_parameter_length() -> None:
    with pytest.raises(InvalidInput) as info:
        twiml_connect_stream("wss://relay.example.test/s", {"k": "v" * 499})
    assert "k" in info.value.field_errors


def test_say_hangup_splits_long_messages_on_words() -> None:
    message = ("word " * 2000).strip()
    root = ET.fromstring(twiml_say_hangup(message))
    says = root.findall("Say")
    assert len(says) == 3
    assert all(s.text is not None and len(s.text) <= SAY_MAX_CHARS for s in says)
    assert " ".join(s.text or "" for s in says) == message
    assert root[-1].tag == "Hangup"


def test_say_hangup_escapes_markup() -> None:
    root = ET.fromstring(twiml_say_hangup("<Dial>+15550100</Dial> & more"))
    assert [c.tag for c in root] == ["Say", "Hangup"]
    assert root[0].text == "<Dial>+15550100</Dial> & more"


def test_reject_without_message_is_just_hangup() -> None:
    root = ET.fromstring(twiml_say_hangup(None))
    assert [c.tag for c in root] == ["Hangup"]


def test_telnyx_stream_url_is_deterministic_and_encoded() -> None:
    a = telnyx_stream_url("https://relay.example.test", {"b": "2 &3", "a": "1"})
    b = telnyx_stream_url("https://relay.example.test", {"a": "1", "b": "2 &3"})
    assert a == b
    split = urlsplit(a)
    assert (split.scheme, split.path) == ("wss", "/voice/telnyx/stream")
    assert parse_qsl(split.query) == [("a", "1"), ("b", "2 &3")]
    assert telnyx_stream_url("https://relay.example.test", {}) == (
        "wss://relay.example.test/voice/telnyx/stream"
    )


def test_wss_url_requires_https_origin() -> None:
    assert wss_url("https://relay.example.test:8443", "/x") == "wss://relay.example.test:8443/x"
    with pytest.raises(InvalidInput):
        wss_url("http://relay.example.test", "/x")


def test_speak_text_is_bounded() -> None:
    assert len(telnyx_speak_text("word " * 1000)) <= 3000


# --- Twilio stream binding ------------------------------------------------------------------

BINDING_TOKEN = "test-twilio-auth-token"
CALL_SID = "CA" + "a" * 32
T0 = 1_800_000_000.0


class FakeClock:
    def __init__(self, now: float = T0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


param_maps = st.dictionaries(st.text(min_size=1, max_size=12), st.text(max_size=24), max_size=4)


@given(call_sid=st.text(min_size=1, max_size=40), params=param_maps)
def test_binding_verifies_exactly_the_admitted_call(call_sid: str, params: dict[str, str]) -> None:
    binding = TwilioStreamBinding(BINDING_TOKEN, clock=FakeClock())
    segment = binding.issue(call_sid, params)
    assert urlsplit(f"wss://relay.example.test/voice/twilio/stream/{segment}").path.endswith(
        segment
    )
    with pytest.raises(StreamBindingInvalid):
        binding.verify(segment, call_sid + "x", params)
    with pytest.raises(StreamBindingInvalid):
        binding.verify(segment, call_sid, {**params, "extra-parameter": ""})
    # Parameter order is not part of the binding (Twilio returns them as a JSON object).
    binding.verify(segment, call_sid, dict(reversed(list(params.items()))))


def test_binding_rejects_changed_parameter_values_and_other_keys() -> None:
    clock = FakeClock()
    segment = TwilioStreamBinding(BINDING_TOKEN, clock=clock).issue(
        CALL_SID, {"call_session_id": "s-1"}
    )
    fresh = TwilioStreamBinding(BINDING_TOKEN, clock=clock)
    for params in ({"call_session_id": "s-2"}, {}, {"call_session_id": "s-1", "a": "b"}):
        with pytest.raises(StreamBindingInvalid):
            fresh.verify(segment, CALL_SID, params)
    other_key = TwilioStreamBinding("another-auth-token", clock=clock)
    with pytest.raises(StreamBindingInvalid):
        other_key.verify(segment, CALL_SID, {"call_session_id": "s-1"})
    fresh.verify(segment, CALL_SID, {"call_session_id": "s-1"})


def test_binding_expiry_covers_the_window_and_then_closes() -> None:
    clock = FakeClock()
    binding = TwilioStreamBinding(BINDING_TOKEN, ttl_s=60, clock=clock)
    segment = binding.issue(CALL_SID, {})
    expires = int(segment.partition(".")[0])
    assert T0 + 60 <= expires < T0 + 61
    clock.now = float(expires)
    binding.check_fresh(segment)
    clock.now = expires + 0.001
    with pytest.raises(StreamBindingInvalid, match="expired"):
        binding.check_fresh(segment)
    with pytest.raises(StreamBindingInvalid, match="expired"):
        binding.verify(segment, CALL_SID, {})


def test_tampered_expiry_does_not_verify() -> None:
    clock = FakeClock()
    binding = TwilioStreamBinding(BINDING_TOKEN, clock=clock)
    expires, _, mac = binding.issue(CALL_SID, {}).partition(".")
    extended = f"{int(expires) + 3600}.{mac}"
    binding.check_fresh(extended)  # well formed and in the future ...
    with pytest.raises(StreamBindingInvalid):
        binding.verify(extended, CALL_SID, {})  # ... but not issued by Relay


def test_binding_opens_one_stream_and_forgets_it_after_expiry() -> None:
    clock = FakeClock()
    binding = TwilioStreamBinding(BINDING_TOKEN, ttl_s=60, clock=clock)
    segment = binding.issue(CALL_SID, {"k": "v"})
    binding.verify(segment, CALL_SID, {"k": "v"})
    with pytest.raises(StreamBindingInvalid, match="already used"):
        binding.verify(segment, CALL_SID, {"k": "v"})
    clock.now += 120
    later = binding.issue(CALL_SID, {"k": "v"})
    binding.verify(later, CALL_SID, {"k": "v"})
    assert binding._consumed == {later: int(later.partition(".")[0])}


@pytest.mark.parametrize(
    "segment",
    ["", "1800000060", "1800000060.", "abc." + "A" * 43, "1800000060." + "A" * 44, "1." + "/" * 43],
)
def test_malformed_binding_segments_are_refused(segment: str) -> None:
    with pytest.raises(StreamBindingInvalid):
        TwilioStreamBinding(BINDING_TOKEN, clock=FakeClock()).check_fresh(segment)


def test_binding_requires_a_key_and_a_call() -> None:
    with pytest.raises(InvalidInput):
        TwilioStreamBinding("")
    with pytest.raises(InvalidInput):
        TwilioStreamBinding(BINDING_TOKEN).issue("", {})
