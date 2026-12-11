"""Explicit availability of each capability, derived from configuration.

Served at ``GET /v1/capabilities`` and logged at startup. A capability that is unavailable
fails closed with the missing settings named (e.g. the voice webhook answers with a short
"line unavailable" message and hangs up; the operator API returns 503 for that feature).
"""

from __future__ import annotations

from dataclasses import dataclass

from relay.config.settings import Settings
from relay.domain.errors import CapabilityUnavailable


@dataclass(frozen=True, slots=True)
class CapabilityStatus:
    name: str
    available: bool
    missing: tuple[str, ...] = ()

    def require(self) -> None:
        if not self.available:
            raise CapabilityUnavailable(self.name, "missing " + ", ".join(self.missing))


def _status(name: str, required: dict[str, object]) -> CapabilityStatus:
    missing = tuple(env for env, value in required.items() if value in (None, ""))
    return CapabilityStatus(name, not missing, missing)


def _all(name: str, *parts: CapabilityStatus) -> CapabilityStatus:
    missing = tuple(dict.fromkeys(m for p in parts for m in p.missing))
    return CapabilityStatus(name, all(p.available for p in parts), missing)


def _any(name: str, *parts: CapabilityStatus) -> CapabilityStatus:
    if any(p.available for p in parts):
        return CapabilityStatus(name, True)
    # Each alternative names its own missing variables, so the message is actionable alone.
    return CapabilityStatus(
        name, False, tuple(f"one of: {p.name} ({', '.join(p.missing)})" for p in parts)
    )


def evaluate_capabilities(s: Settings) -> dict[str, CapabilityStatus]:
    public = {"RELAY_HTTP__PUBLIC_BASE_URL": s.http.public_base_url}
    database = _status("database", {"RELAY_DATABASE__URL": s.database.url})
    workflows = _status("workflows", {"RELAY_TEMPORAL__ADDRESS": s.temporal.address})
    twilio_voice = _status(
        "voice.carrier.twilio",
        {
            "RELAY_TWILIO__ACCOUNT_SID": s.twilio.account_sid,
            "RELAY_TWILIO__AUTH_TOKEN": s.twilio.auth_token,
            **public,
        },
    )
    telnyx_voice = _status(
        "voice.carrier.telnyx",
        {
            "RELAY_TELNYX__API_KEY": s.telnyx.api_key,
            "RELAY_TELNYX__PUBLIC_KEY": s.telnyx.public_key,
            **public,
        },
    )
    if s.voice.recognizer == "deepgram":
        recognition = _status("speech.recognition", {"RELAY_DEEPGRAM__API_KEY": s.deepgram.api_key})
    else:
        recognition = _status(
            "speech.recognition", {"RELAY_ASSEMBLYAI__API_KEY": s.assemblyai.api_key}
        )
    if s.voice.synthesizer == "elevenlabs":
        synthesis = _status(
            "speech.synthesis",
            {
                "RELAY_ELEVENLABS__API_KEY": s.elevenlabs.api_key,
                "RELAY_ELEVENLABS__VOICE_ID": s.elevenlabs.voice_id,
            },
        )
    else:
        synthesis = _status(
            "speech.synthesis",
            {
                "RELAY_CARTESIA__API_KEY": s.cartesia.api_key,
                "RELAY_CARTESIA__VOICE_ID": s.cartesia.voice_id,
            },
        )
    dialogue = _status("dialogue", {"RELAY_ANTHROPIC__API_KEY": s.anthropic.api_key})
    carrier = _any("voice.carrier", twilio_voice, telnyx_voice)
    voice = _all("voice", carrier, recognition, synthesis, dialogue, database)
    sms = _status(
        "messaging.sms",
        {
            "RELAY_TWILIO__ACCOUNT_SID": s.twilio.account_sid,
            "RELAY_TWILIO__AUTH_TOKEN": s.twilio.auth_token,
            "RELAY_TWILIO__MESSAGING_SERVICE_SID or RELAY_TWILIO__FROM_NUMBER": (
                s.twilio.messaging_service_sid or s.twilio.from_number
            ),
            **public,
        },
    )
    email = _status(
        "messaging.email",
        {
            "RELAY_SENDGRID__API_KEY": s.sendgrid.api_key,
            "RELAY_SENDGRID__FROM_EMAIL": s.sendgrid.from_email,
        },
    )
    email_inbound = _status(
        "messaging.email.inbound",
        {"RELAY_SENDGRID__INBOUND_TOKEN": s.sendgrid.inbound_token, **public},
    )
    pms = _status(
        "pms.buildium",
        {
            "RELAY_BUILDIUM__CLIENT_ID": s.buildium.client_id,
            "RELAY_BUILDIUM__CLIENT_SECRET": s.buildium.client_secret,
        },
    )
    paging_webhook = _status(
        "paging.webhook",
        {
            "RELAY_PAGING__WEBHOOK_URL": s.paging.webhook_url,
            "RELAY_PAGING__WEBHOOK_SECRET": s.paging.webhook_secret,
        },
    )
    pagerduty = _status(
        "paging.pagerduty", {"RELAY_PAGING__PAGERDUTY_ROUTING_KEY": s.paging.pagerduty_routing_key}
    )
    paging = _any("paging", paging_webhook, pagerduty)
    operator_auth = _status(
        "operator_auth",
        {"RELAY_OIDC__ISSUER": s.oidc.issuer, "RELAY_OIDC__AUDIENCE": s.oidc.audience},
    )
    statuses = [
        database,
        workflows,
        twilio_voice,
        telnyx_voice,
        carrier,
        recognition,
        synthesis,
        dialogue,
        voice,
        sms,
        email,
        email_inbound,
        pms,
        paging_webhook,
        pagerduty,
        paging,
        operator_auth,
    ]
    return {st.name: st for st in statuses}
