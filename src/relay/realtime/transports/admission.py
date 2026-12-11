"""Call admission artefacts: TwiML for Twilio, Call Control commands for Telnyx.

Twilio: the voice webhook answers with TwiML. Accepted calls get
``<Connect><Stream url="wss://.../voice/twilio/stream/<binding>">`` with one ``<Parameter>``
per ``CallAdmission.stream_parameters``; Twilio rejects Stream URLs with a query string, and
returns the parameters in the ``start`` message's ``customParameters``. ``<Connect>`` blocks
the rest of the document while the socket is open, and nothing follows it, so the call ends
when the stream does. The ``<binding>`` path segment (``TwilioStreamBinding``) makes every
Stream URL -- and so every handshake signature -- specific to one admitted call and short-lived.

Telnyx: admission is a REST ``answer`` with the stream settings; the stream URL carries the
parameters as a query string, which the signed WebSocket handshake covers. Rejections with a
message are answer -> speak -> (on ``call.speak.ended``) hangup; without a message, reject.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import math
import re
import time
from collections.abc import Awaitable, Callable, Mapping
from urllib.parse import urlencode, urlsplit
from xml.etree import ElementTree as ET

from relay.domain.errors import InvalidInput, ProviderError
from relay.realtime.contracts import CallAdmission, CallHandler, IncomingCall
from relay.realtime.transports.errors import StreamBindingInvalid
from relay.realtime.transports.rest import TelnyxCallControlApi

log = logging.getLogger(__name__)

TWILIO_STREAM_PATH = "/voice/twilio/stream"
"""Prefix of Twilio Stream URLs; each admitted call gets ``TWILIO_STREAM_PATH/<binding>``."""
TWILIO_STREAM_TTL_S = 60.0
"""How long after admission the Stream URL can open a media stream. Twilio connects the
stream as soon as it executes the TwiML (normally well under a second); the margin absorbs
clock differences between the replica that admitted the call and the one that takes the
socket."""
TELNYX_STREAM_PATH = "/voice/telnyx/stream"

SAY_MAX_CHARS = 4096
"""Twilio's per-``<Say>`` limit; longer text is split across several ``<Say>`` verbs."""
TWILIO_PARAMETER_MAX_CHARS = 500
"""Twilio: the combined length of a ``<Parameter>``'s name and value must be under 500."""
TELNYX_SPEAK_MAX_CHARS = 3000

DEFAULT_UNAVAILABLE_MESSAGE = "This line is not available right now. Please call again later."
ADMIT_TIMEOUT_S = 3.0
"""Bound on ``CallHandler.admit``: carriers wait on the admission (Twilio's voice webhook
has a 15 s ceiling); a slow host must turn into a polite rejection, not dead air."""
DEFAULT_TELNYX_VOICE = "AWS.Polly.Joanna-Neural"

TELNYX_REJECT_STATE = base64.b64encode(b"relay:reject").decode("ascii")
"""``client_state`` attached to the rejection ``speak`` so its ``call.speak.ended`` webhook can
be told apart from any other speech on the call (Telnyx requires base64 client_state)."""


def wss_url(public_base_url: str, path: str) -> str:
    """``https://host[:port]`` + path -> ``wss://host[:port]/path``."""
    parts = urlsplit(public_base_url)
    if parts.scheme != "https" or not parts.netloc:
        raise InvalidInput("public_base_url must be an https:// origin")
    return f"wss://{parts.netloc}{path}"


# --- Twilio TwiML ----------------------------------------------------------------------------

_XML_ILLEGAL = re.compile("[^\t\n\r\x20-\ud7ff\ue000-\ufffd\U00010000-\U0010ffff]")
"""Characters outside the XML 1.0 ``Char`` production. ElementTree escapes markup but writes
these through verbatim, producing a document no XML parser (Twilio's included) accepts."""


def _document(response: ET.Element) -> str:
    body = ET.tostring(response, encoding="unicode", short_empty_elements=True)
    return '<?xml version="1.0" encoding="UTF-8"?>' + body


def twiml_connect_stream(stream_url: str, parameters: Mapping[str, str]) -> str:
    split = urlsplit(stream_url)
    if split.scheme != "wss":
        raise InvalidInput("Twilio Media Streams require a wss:// stream URL")
    if split.query or split.fragment or "?" in stream_url or "#" in stream_url:
        raise InvalidInput("Twilio Stream URLs must not carry a query string or fragment")
    errors: dict[str, str] = {}
    for name, value in parameters.items():
        if not name:
            errors[name] = "parameter name must not be empty"
        elif len(name) + len(value) >= TWILIO_PARAMETER_MAX_CHARS:
            errors[name] = f"name and value must total under {TWILIO_PARAMETER_MAX_CHARS} chars"
        elif _XML_ILLEGAL.search(name) or _XML_ILLEGAL.search(value):
            errors[name] = "name and value must contain only characters allowed in XML"
    if errors:
        raise InvalidInput("invalid stream parameters", field_errors=errors)
    response = ET.Element("Response")
    connect = ET.SubElement(response, "Connect")
    stream = ET.SubElement(connect, "Stream", {"url": stream_url})
    for name, value in parameters.items():
        ET.SubElement(stream, "Parameter", {"name": name, "value": value})
    return _document(response)


def twiml_say_hangup(message: str | None) -> str:
    """``<Say>`` (split at Twilio's length limit) followed by ``<Hangup/>``."""
    response = ET.Element("Response")
    for chunk in _split_text(message or "", SAY_MAX_CHARS):
        ET.SubElement(response, "Say").text = chunk
    ET.SubElement(response, "Hangup")
    return _document(response)


def _split_text(text: str, limit: int) -> list[str]:
    # Spoken text is host wording or policy configuration; characters XML cannot carry are
    # dropped rather than failing the rejection (the caller must still hear something).
    text = " ".join(_XML_ILLEGAL.sub("", text).split())
    chunks: list[str] = []
    while len(text) > limit:
        cut = text.rfind(" ", 0, limit + 1)
        cut = cut if cut > 0 else limit
        chunks.append(text[:cut].strip())
        text = text[cut:].strip()
    if text:
        chunks.append(text)
    return chunks


# --- Twilio stream binding -------------------------------------------------------------------

_BINDING_RE = re.compile(r"^(?P<expires>[0-9]{1,12})\.(?P<mac>[A-Za-z0-9_-]{43})$")
_BINDING_KEY_LABEL = b"relay/twilio-media-stream-binding/v1"


class TwilioStreamBinding:
    """Per-call Stream URLs for Twilio Media Streams.

    Why: Twilio's ``X-Twilio-Signature`` on the WebSocket handshake covers only the URL and
    carries no timestamp, and everything after the handshake (``callSid``, ``streamSid``,
    ``customParameters``) arrives in an unsigned ``start`` frame. With one fixed Stream URL the
    signature would be a constant: one observed value would authenticate handshakes forever,
    and the ``start`` frame could then name any call on the account -- which the transport's
    REST hangup would end with the account credentials.

    The binding is the path segment ``<expires>.<mac>`` where ``mac`` is HMAC-SHA256 over
    ``(expires, CallSid, stream parameters)``. ``CallSid`` comes from the *signed* voice
    webhook, so the binding ties the stream to the call Relay admitted:

    * every call has a different Stream URL, hence a different handshake signature;
    * a URL stops opening streams ``ttl_s`` after admission (checked before ``accept``);
    * ``start.callSid`` and ``start.customParameters`` must be exactly the admitted ones
      (checked before a transport exists, so a stream that fails the binding can never reach
      the REST hangup -- the socket is closed instead);
    * a binding opens one stream per process (``verify`` consumes it). Twilio opens each
      stream once; refusing a second use on another replica within ``ttl_s`` needs shared
      state and is the call host's job (it owns the session row).

    The MAC key is derived from the account auth token with a fixed label, so no further
    secret has to be provisioned and the key is separated from Twilio's own use of the
    token. Whoever holds the auth token can call the REST API directly, so deriving from it
    gives an attacker nothing new. Rotating the auth token invalidates bindings issued in the
    last ``ttl_s`` -- calls that are still connecting at that moment are refused.
    """

    def __init__(
        self,
        auth_token: str,
        *,
        ttl_s: float = TWILIO_STREAM_TTL_S,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if not auth_token:
            raise InvalidInput("a Twilio auth token is required to bind stream URLs")
        if ttl_s <= 0:
            raise InvalidInput("stream binding ttl must be positive")
        self._key = hmac.new(auth_token.encode(), _BINDING_KEY_LABEL, hashlib.sha256).digest()
        self._ttl_s = ttl_s
        self._clock = clock
        self._consumed: dict[str, int] = {}

    def issue(self, call_sid: str, parameters: Mapping[str, str]) -> str:
        """The path segment for a call admitted from a verified voice webhook."""
        if not call_sid:
            raise InvalidInput("a CallSid is required to bind a stream URL")
        expires = math.ceil(self._clock() + self._ttl_s)
        return f"{expires}.{self._mac(expires, call_sid, parameters)}"

    def check_fresh(self, binding: str) -> None:
        """Before ``accept``: the segment is well formed and not expired. Raises
        ``StreamBindingInvalid``. (The MAC needs the ``start`` frame; see ``verify``.)"""
        self._parse_fresh(binding)

    def verify(self, binding: str, call_sid: str, parameters: Mapping[str, str]) -> None:
        """After ``start``: the stream's call and parameters are the admitted ones, the
        binding is still fresh, and it has not opened a stream before (in this process).
        Consumes the binding on success. Raises ``StreamBindingInvalid``."""
        expires = self._parse_fresh(binding)
        mac = binding.rpartition(".")[2]
        if not hmac.compare_digest(mac, self._mac(expires, call_sid, parameters)):
            raise StreamBindingInvalid(
                "twilio", "start does not match the call this stream URL was issued for"
            )
        now = self._clock()
        for used, used_expires in list(self._consumed.items()):
            if used_expires < now:
                del self._consumed[used]
        if binding in self._consumed:
            raise StreamBindingInvalid("twilio", "stream URL was already used")
        self._consumed[binding] = expires

    def _parse_fresh(self, binding: str) -> int:
        match = _BINDING_RE.match(binding)
        if match is None:
            raise StreamBindingInvalid("twilio", "stream URL has no valid call binding")
        expires = int(match["expires"])
        if self._clock() > expires:
            raise StreamBindingInvalid("twilio", "stream URL has expired")
        return expires

    def _mac(self, expires: int, call_sid: str, parameters: Mapping[str, str]) -> str:
        # JSON of a fixed-shape array is an unambiguous encoding (no separator collisions).
        canonical = json.dumps(
            ["v1", expires, call_sid, sorted(parameters.items())],
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode()
        digest = hmac.new(self._key, canonical, hashlib.sha256).digest()
        return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


# --- Telnyx ----------------------------------------------------------------------------------


def telnyx_stream_url(public_base_url: str, parameters: Mapping[str, str]) -> str:
    """Stream URL for the ``answer`` command. Parameters are sorted so the URL -- and the
    string Telnyx signs on the WebSocket handshake -- is deterministic per admission."""
    base = wss_url(public_base_url, TELNYX_STREAM_PATH)
    if not parameters:
        return base
    return f"{base}?{urlencode(sorted(parameters.items()))}"


def telnyx_speak_text(message: str) -> str:
    text = " ".join(message.split())
    if len(text) <= TELNYX_SPEAK_MAX_CHARS:
        return text
    cut = text.rfind(" ", 0, TELNYX_SPEAK_MAX_CHARS)
    return text[: cut if cut > 0 else TELNYX_SPEAK_MAX_CHARS]


# --- admission -------------------------------------------------------------------------------


async def admit_within(
    handler: CallHandler, call: IncomingCall, *, timeout_s: float = ADMIT_TIMEOUT_S
) -> CallAdmission:
    """``handler.admit`` bounded by ``timeout_s``; a timeout or an unexpected failure becomes
    a rejection with the unavailable message (the caller hears why the call ends)."""
    try:
        async with asyncio.timeout(timeout_s):
            return await handler.admit(call)
    except TimeoutError:
        log.warning(
            "%s call %s: admission timed out after %.1fs", call.carrier, call.call_id, timeout_s
        )
    except Exception:
        log.exception("%s call %s: admission failed", call.carrier, call.call_id)
    return CallAdmission(accepted=False, reject_message=DEFAULT_UNAVAILABLE_MESSAGE)


class TelnyxAdmission:
    """Turns ``call.initiated`` / ``call.speak.ended`` webhooks into Call Control commands.

    Every command carries a ``command_id`` derived from the call control id, so a retried
    webhook, or the same webhook handled by another replica, cannot answer or hang up twice.
    """

    def __init__(
        self,
        handler: CallHandler,
        api: TelnyxCallControlApi,
        public_base_url: str,
        *,
        admit_timeout_s: float = ADMIT_TIMEOUT_S,
        voice: str = DEFAULT_TELNYX_VOICE,
    ) -> None:
        self._handler = handler
        self._api = api
        self._public_base_url = public_base_url
        self._admit_timeout_s = admit_timeout_s
        self._voice = voice

    async def on_call_initiated(
        self, call_control_id: str, from_number: str, to_number: str
    ) -> None:
        call = IncomingCall("telnyx", call_control_id, from_number, to_number)
        admission = await admit_within(self._handler, call, timeout_s=self._admit_timeout_s)
        if not admission.accepted:
            await self.reject(call_control_id, admission.reject_message)
            return
        url = telnyx_stream_url(self._public_base_url, admission.stream_parameters)
        try:
            await self._api.answer_with_stream(call_control_id, url)
        except ProviderError as exc:
            log.warning("telnyx call %s: answer failed: %s", call_control_id, exc)
            if not exc.ambiguous:
                # Definitely not answered: end the ringing call instead of leaving it to time
                # out. After an ambiguous failure the call may be live; leave it to the stream.
                await self._best_effort(
                    self._api.reject(call_control_id, "TEMPORARILY_UNAVAILABLE")
                )
            raise

    async def reject(self, call_control_id: str, message: str | None) -> None:
        if not message:
            await self._api.reject(call_control_id, "CALL_REJECTED")
            return
        await self._api.answer_plain(call_control_id)
        try:
            await self._api.speak(
                call_control_id,
                telnyx_speak_text(message),
                voice=self._voice,
                client_state=TELNYX_REJECT_STATE,
            )
        except ProviderError:
            await self._best_effort(self._api.hangup(call_control_id))
            raise

    async def on_speak_ended(self, call_control_id: str, client_state: str | None) -> None:
        """Hang up once the rejection message has been spoken (or the caller left)."""
        if client_state == TELNYX_REJECT_STATE:
            await self._api.hangup(call_control_id)

    @staticmethod
    async def _best_effort(command: Awaitable[None]) -> None:
        try:
            await command
        except ProviderError as exc:
            log.warning("telnyx follow-up command failed: %s", exc)
