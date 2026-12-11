"""Names of spans, attributes and metric instruments (the observability contract).

Components create instruments through ``relay.observability.instruments`` using only these
names, so dashboards and alerts do not depend on which package emits them. Latencies are
milliseconds, histograms unless stated.
"""

from __future__ import annotations

TRACER_NAME = "relay"
METER_NAME = "relay"

# Spans
SPAN_VOICE_SESSION = "voice.session"
SPAN_VOICE_TURN = "voice.turn"
SPAN_VOICE_LLM = "voice.llm"
SPAN_VOICE_TTS = "voice.tts"
SPAN_VOICE_TOOL = "voice.tool"
SPAN_VOICE_INTERRUPT = "voice.interrupt"
SPAN_TEXT_TURN = "text.turn"
SPAN_INBOX_ROUTE = "inbox.route"
SPAN_OUTBOX_DELIVER = "outbox.deliver"
SPAN_PMS_CALL = "pms.call"
SPAN_SAFETY_ESCALATE = "safety.escalate"

# Span / metric attributes
ATTR_CONVERSATION_ID = "relay.conversation_id"
ATTR_CALL_SESSION_ID = "relay.call_session_id"
ATTR_TURN_ID = "relay.turn_id"
ATTR_CARRIER = "relay.carrier"
ATTR_PROVIDER = "relay.provider"
ATTR_CHANNEL = "relay.channel"
ATTR_INTERRUPTED = "relay.interrupted"
ATTR_ENDPOINT_REASON = "relay.endpoint_reason"
ATTR_SPECULATIVE_HIT = "relay.speculative_hit"
ATTR_TOOL_NAME = "relay.tool"
ATTR_OUTCOME = "relay.outcome"
ATTR_REASON = "relay.reason"
"""Why something was dropped or rejected (e.g. ``late``, ``malformed``, a provider code)."""
ATTR_OPERATION = "relay.operation"
"""Provider operation; for a PMS call the method and path template with ids replaced (e.g.
``GET /v1/rentals/units/{id}``), so it carries no resident identifiers."""
ATTR_PATH = "relay.path"
"""What started a safety escalation: ``detection`` (a message or utterance) or ``retry`` (an
owed report completed later). Whether on-call was paged directly is in ``ATTR_OUTCOME``."""

# Voice latency histograms (ms)
M_ENDPOINT_TO_FIRST_TOKEN = "relay.voice.endpoint_to_first_token"
M_ENDPOINT_TO_FIRST_AUDIO = "relay.voice.endpoint_to_first_audio"
M_FIRST_TOKEN_TO_FIRST_AUDIO = "relay.voice.first_token_to_first_audio"
M_BARGE_IN_TO_CLEAR = "relay.voice.barge_in_to_clear"
"""From barge-in confirmation to ``clear`` handed to the transport."""
M_RECONCILE_WAIT = "relay.voice.reconcile_wait"

# Voice counters / gauges
M_ACTIVE_SESSIONS = "relay.voice.active_sessions"  # up-down counter
M_TURNS = "relay.voice.turns"
M_BARGE_INS = "relay.voice.barge_ins"
M_BACKCHANNELS_IGNORED = "relay.voice.backchannels_ignored"
M_INBOUND_FRAMES_DROPPED = "relay.voice.inbound_frames_dropped"
M_PROVIDER_ERRORS = "relay.provider.errors"

# Messaging / delivery
M_OUTBOX_DELIVERED = "relay.outbox.delivered"
M_OUTBOX_FAILED = "relay.outbox.failed"
M_OUTBOX_AMBIGUOUS = "relay.outbox.ambiguous"
M_OUTBOX_LAG = "relay.outbox.lag"  # ms from enqueue to provider acceptance
M_OUTBOX_UNDELIVERABLE = "relay.outbox.undeliverable"
"""Gauge: pending outbox rows on a channel (``ATTR_CHANNEL``) with no configured deliverer.
Anything above zero for ``page`` is an emergency page nobody receives on that channel."""
M_INBOX_ROUTED = "relay.inbox.routed"
M_INBOX_LAG = "relay.inbox.lag"
"""ms from receipt to the start (``ATTR_OUTCOME=claimed``) and end (the route outcome, or
``failed``) of each routing attempt."""
M_PMS_CALL = "relay.pms.call"  # ms per PMS request; ATTR_PROVIDER, ATTR_OPERATION, ATTR_OUTCOME

# Safety
M_SAFETY_ESCALATIONS = "relay.safety.escalations"
"""Counter, ``ATTR_OUTCOME`` in ``SAFETY_OUTCOMES``, ``ATTR_PATH`` and ``ATTR_CHANNEL``.
Alert on ``direct_page`` and ``report_owed`` (the workflow service was unreachable) and on
any ``failed``."""
SAFETY_OUTCOMES = (
    "created",
    "follow_up",
    "direct_page",
    "report_owed",
    "report_completed",
    "failed",
)
M_WEBHOOK_REJECTED = "relay.webhook.rejected"  # signature failures by provider
