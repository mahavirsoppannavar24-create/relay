# Integrations

Each external system Relay talks to: what Relay uses it for, the credentials and provider-side
setup it needs, the configuration keys, how authentication works in each direction, and how
failures are handled.

General rules that apply to every adapter:

- If a provider is not configured, the capability that depends on it reports itself
  unavailable and names the missing variables (`relay capabilities`,
  `GET /v1/capabilities`). Relay never switches to another provider or to a simulation.
- Outbound HTTP calls go through one shared error classifier
  (`relay.integrations.httpclient`):

  | Outcome | Meaning |
  |---|---|
  | Connect error | Retryable, not ambiguous (nothing was sent) |
  | Write/read failure mid-exchange | Ambiguous: the request may have been processed |
  | 429 | `RateLimited` (honours `Retry-After`) |
  | 408, 5xx | Retryable |
  | 502/504 on a non-idempotent method | Ambiguous |
  | Other 4xx | Permanent |

  Secrets are redacted from error messages.
- Every inbound webhook and media handshake is verified before anything is parsed or
  stored. Signatures that cover a URL are computed over `RELAY_HTTP__PUBLIC_BASE_URL` plus
  the request path and query, never over the `Host` header, which a proxy may have
  rewritten. A rejected request answers 403 and increments `relay.webhook.rejected`.
- Every adapter follows the provider's published documentation and has been exercised
  against local fake servers and fixtures built from documented payloads. None has been
  exercised against the live service. Points the documentation left open are listed under
  "Unconfirmed" for each provider.

## Contents

- [Twilio Voice (Media Streams)](#twilio-voice-media-streams)
- [Telnyx Call Control](#telnyx-call-control)
- [Deepgram (speech recognition)](#deepgram-speech-recognition)
- [AssemblyAI (speech recognition)](#assemblyai-speech-recognition)
- [ElevenLabs (speech synthesis)](#elevenlabs-speech-synthesis)
- [Cartesia (speech synthesis)](#cartesia-speech-synthesis)
- [Anthropic (dialogue model)](#anthropic-dialogue-model)
- [Twilio Programmable Messaging (SMS)](#twilio-programmable-messaging-sms)
- [SendGrid (e-mail)](#sendgrid-e-mail)
- [Paging: PagerDuty and signed webhook](#paging-pagerduty-and-signed-webhook)
- [Buildium (property-management system)](#buildium-property-management-system)
- [Temporal](#temporal)
- [OIDC identity provider](#oidc-identity-provider)
- [OpenTelemetry collector](#opentelemetry-collector)

## Twilio Voice (Media Streams)

Relay uses Twilio Voice for inbound phone calls. The voice webhook returns TwiML that
connects the call to a bidirectional Media Stream, and Relay sends and receives 8 kHz mu-law
audio, marks and `clear` over that WebSocket.

It is configured with `RELAY_TWILIO__ACCOUNT_SID`, `RELAY_TWILIO__AUTH_TOKEN` and
`RELAY_HTTP__PUBLIC_BASE_URL`. Optional keys are `RELAY_TWILIO__SHARED_SIGNING_KEYS` (JSON
object of key id to secret, for webhooks configured through Twilio's Webhooks configuration
API, which are signed with the key named in `X-Twilio-Webhooks-Signature-Settings`) and
`RELAY_TWILIO__API_BASE_URL`. Voice also needs a recognizer, a synthesizer and the dialogue
model.

In Twilio, set the following for each number:

| Setting | Value |
|---|---|
| A call comes in (HTTP POST) | `https://<public>/voice/twilio/inbound` |
| Call status changes (HTTP POST, at least `completed`) | `https://<public>/voice/twilio/status` |

Register the number with `relay endpoint add --channel voice --provider twilio`.

Authentication:

- Webhooks carry `X-Twilio-Signature`, which is checked against the auth token and any
  shared signing keys.
- The Media Streams handshake signature covers only the URL and has no timestamp, and the
  `start` frame that follows is unsigned. A fixed stream URL would therefore have a constant
  signature, so Relay issues one stream URL per admitted call:
  `wss://<public>/voice/twilio/stream/<expires>.<mac>`.
  - `mac` is HMAC-SHA256 over the expiry, the `CallSid` from the signed voice webhook, and
    the stream parameters.
  - The key is derived from the auth token with a fixed label, so no extra secret is needed.
  - The URL is valid for 60 s after admission, checked before the WebSocket is accepted.
  - `start.callSid` and `start.customParameters` must equal the admitted values.
  - A binding opens at most one stream per process.

  A stream that fails any check is closed before a transport exists, so it can never reach
  the REST hangup. Rotating the auth token invalidates bindings issued in the previous 60 s.
- The handshake signature is accepted over the `wss://` or `https://` form of the URL, with
  or without a trailing slash.
- Outbound hangup uses the REST API with account SID and auth token:
  `POST /2010-04-01/Accounts/{sid}/Calls/{CallSid}.json` with `Status=completed`.

Behaviour:

- A rejected call (unknown number, voice unavailable, at capacity, draining, admission too
  slow) gets HTTP 200 with `<Say>` + `<Hangup>`, so the caller hears a reason.
- Only the call session id is sent as a `<Parameter>`.
- Final call statuses (`completed`, `busy`, `failed`, `no-answer`, `canceled`) close call
  sessions that never connected media.
- A `stop` that Relay did not cause is treated as caller hangup. A hangup on an
  already-ended call (error 21220) counts as success.

Unconfirmed:

- The exact URL form Twilio signs for the WebSocket handshake (hence the variants above).
- That error 21220 is what an already-ended call returns.
- Fields of the `connected` message beyond `event`.

Relay never sends the outbound `dtmf` message.

## Telnyx Call Control

Relay uses Telnyx for inbound phone calls through Call Control with bidirectional RTP media
streaming.

It is configured with `RELAY_TELNYX__API_KEY`, `RELAY_TELNYX__PUBLIC_KEY` (base64 Ed25519
public key from the Telnyx portal) and `RELAY_HTTP__PUBLIC_BASE_URL`. Optional keys are
`RELAY_TELNYX__API_BASE_URL` and `RELAY_TELNYX__SPEAK_VOICE` (default
`AWS.Polly.Joanna-Neural`, used only for spoken rejections).

In Telnyx, create a Call Control application whose webhook URL is
`https://<public>/voice/telnyx/webhook` and assign the number to it. Register the number
with `relay endpoint add --channel voice --provider telnyx`.

Authentication:

- Webhooks: Ed25519 signature (`telnyx-signature-ed25519`, `telnyx-timestamp`) over
  `timestamp|body`, with a 300 s tolerance.
- Media stream handshake: the same signature scheme over `timestamp|stream_url`, where the
  stream URL includes a query that Relay built and signed when it answered.
- Outbound commands use `Authorization: Bearer <api key>`.

Behaviour:

- On `call.initiated` (incoming), Relay admits the call and sends `answer` with:
  - `stream_url`;
  - `stream_track=inbound_track` and `stream_codec=PCMU`;
  - `stream_bidirectional_mode=rtp` and `stream_bidirectional_codec=PCMU`;
  - `enable_reconnect=false`;
  - `command_id = derive_key("telnyx.answer", call_control_id)`.

  A stream whose `start` media format is not PCMU/8000 is refused.
- Telnyx does not guarantee the order of media frames, so Relay re-sequences them by
  `sequence_number`.
- Webhooks are acknowledged right after verification; admission and `answer` run as
  background tasks.
- Duplicate webhook ids are absorbed in memory per replica. Across replicas, idempotency
  relies on Telnyx de-duplicating `command_id` per call.
- To reject a call, Relay answers without a stream, sends `speak` with a marked
  `client_state`, and hangs up on the matching `call.speak.ended`. There is no fallback timer.
- Stream error 100005 (rate limit) is non-fatal. Other stream errors end the call as
  transport lost.
- `call.hangup` is passed to the call status sink. Hangup error 90018 ("call has already
  ended") counts as success.

Unconfirmed:

- Whether Telnyx signs the stream URL byte-for-byte as given. If it re-encodes, the
  handshake fails closed.
- Whether media frames can precede `start`. Up to 50 early frames are kept.
- The HTTP status that carries 90018.
- The RTP timestamp origin.
- Availability of the default speak voice per account.

## Deepgram (speech recognition)

Deepgram provides streaming speech-to-text during calls (`RELAY_VOICE__RECOGNIZER=deepgram`,
the default).

It is configured with `RELAY_DEEPGRAM__API_KEY`, and optionally `MODEL` (`nova-3`),
`LANGUAGE` (`en-US`), `BASE_URL`, `ENDPOINTING_MS` (300) and `UTTERANCE_END_MS` (1000,
provider range 1000-5000).

Relay authenticates with `Authorization: Token <key>` on the WebSocket upgrade to
`wss://api.deepgram.com/v1/listen`.

Behaviour:

- Audio is streamed as `encoding=mulaw&sample_rate=8000`, with interim results, VAD events
  and `utterance_end_ms`.
- Final segments accumulate until `speech_final`. `UtteranceEnd` closes a turn when
  endpointing never fires.
- `finalize()` starts a new turn and sends `Finalize`. Nothing waits for a `from_finalize`
  response, because the documentation does not guarantee one.
- A `KeepAlive` is sent after 3 s without audio.
- Close code 1008 (bad audio) is not retryable. 1011 and abnormal closes are retryable. The
  engine reopens the stream once (see
  [voice-semantics.md](voice-semantics.md#failures-inside-a-call)).

Unconfirmed: whether project-scoped tokens need `Bearer` instead of `Token`; close codes
seen in practice.

## AssemblyAI (speech recognition)

AssemblyAI provides streaming speech-to-text (`RELAY_VOICE__RECOGNIZER=assemblyai`) through
Universal Streaming v3.

It is configured with `RELAY_ASSEMBLYAI__API_KEY`, and optionally `SPEECH_MODEL` (default
`assemblyai-stt-3-7-realtime-agent`; the API requires a model on every connection),
`BASE_URL`, `MIN_TURN_SILENCE_MS` and `MAX_TURN_SILENCE_MS` (leaving these unset keeps the
provider defaults).

Relay authenticates with `Authorization: <key>` (no scheme) on the upgrade to
`wss://streaming.assemblyai.com/v3/ws`.

Behaviour:

- Audio is sent as `encoding=pcm_mulaw` in 100 ms chunks; a short final remainder is padded
  with silence.
- `open()` waits for `Begin`, because authentication failures arrive after the upgrade as an
  error message and close 1008.
- 1008 is not retryable, except "Too many concurrent sessions", which is treated as rate
  limiting.
- `finalize()` sends `ForceEndpoint`.

Unconfirmed: whether `ForceEndpoint` on an empty turn always yields an empty end-of-turn
message (the adapter does not wait for one).

## ElevenLabs (speech synthesis)

ElevenLabs provides streaming text-to-speech (`RELAY_VOICE__SYNTHESIZER=elevenlabs`, the
default) over the multi-context WebSocket.

It is configured with `RELAY_ELEVENLABS__API_KEY` and `RELAY_ELEVENLABS__VOICE_ID`, and
optionally `MODEL_ID` (`eleven_flash_v2_5`), `BASE_URL` and `OUTPUT_SOURCE` (`ulaw_8000` or
`pcm_8000`).

Relay authenticates with the `xi-api-key` header on the upgrade to
`wss://api.elevenlabs.io/v1/text-to-speech/{voice_id}/multi-stream-input`.

Behaviour:

- Each call uses one connection, and each utterance one context. Every text push is sent with
  `flush: true`, since the engine already chunks at clause boundaries.
- Cancelling an utterance sends `close_context`.
- Character alignment supplies the text offsets used for playback marks.
- With `OUTPUT_SOURCE=pcm_8000`, audio is requested as PCM and encoded to mu-law locally.
- The socket closes after the provider's inactivity timeout and is reopened lazily.

Unconfirmed: whether `ulaw_8000` is accepted on the multi-context endpoint (it is listed
for the HTTP streaming endpoint), which is why `pcm_8000` exists; whether the final marker
is `isFinal` or `is_final` (both are accepted).

## Cartesia (speech synthesis)

Cartesia provides streaming text-to-speech (`RELAY_VOICE__SYNTHESIZER=cartesia`).

It is configured with `RELAY_CARTESIA__API_KEY` and `RELAY_CARTESIA__VOICE_ID`, and
optionally `MODEL_ID` (`sonic-3`), `API_VERSION` (`2026-08-14`) and `BASE_URL`.

Relay authenticates with the `X-API-Key` header on the upgrade to
`wss://api.cartesia.ai/tts/websocket?cartesia_version=<version>`.

Behaviour:

- Output is raw `pcm_mulaw` at 8 kHz, with word timestamps for playback marks and
  `max_buffer_delay_ms=0`.
- Cartesia contexts expire shortly after their last output. When an utterance has been idle
  for 0.75 s after audio, the adapter continues in a new context and holds that context's
  output until the old one finishes, so audio stays in order.
- Cancel stops only generation that has not started; audio already queued is dropped by the
  pacer flush.

Unconfirmed: whether word timestamps are relative to the start of each context's audio
(the adapter assumes so and offsets them).

## Anthropic (dialogue model)

Relay uses the Anthropic model for voice dialogue, text replies, the triage second opinion
(classifier) and rolling conversation summaries.

It is configured with `RELAY_ANTHROPIC__API_KEY`, and optionally `VOICE_MODEL`,
`CLASSIFY_MODEL`, `SUMMARIZE_MODEL` (default `claude-haiku-5-5`), `TEXT_MODEL` (default
`claude-sonnet-5-5`), `TIMEOUT_S` (30, overall per request including retries) and
`FIRST_EVENT_TIMEOUT_S` (10, per attempt, until `message_start`).

Relay authenticates with the API key through the official SDK.

Behaviour:

- Responses are streamed. The SDK's own retries are disabled. The adapter retries
  retryable errors (429, 408, 409, 5xx, overload) with jitter, honouring `retry-after`, but
  only before the first event has been yielded. An error after output has started is never
  retried.
- Prompt caching is set on the stable system prefix and the tool list.
- `stop_reason=refusal` is surfaced as a refusal. The text responder then hands off to
  staff.
- Reasoning blocks are kept in an in-process cache and replayed only within the current
  tool loop.
- Invalid tool input before any output is retried. After output it is an error.

When the model fails:

- Voice: one retry within the turn if nothing reached the caller, otherwise the fallback
  line and hangup.
- Text: a holding reply worded from policy, a `handoff.requested` event and a notice to the
  policy's escalation contact (at most one per conversation every 4 hours); the
  conversation is listed by `GET /v1/handoffs` and in the console's Attention view.
- Triage: the deterministic result stands and the request is flagged
  `classifier_unavailable`.
- Summaries: the context uses the events directly.

Unconfirmed: whether cache hits occur at the configured models' minimum cacheable
length.

## Twilio Programmable Messaging (SMS)

Relay uses Twilio Messaging for outbound SMS (prompts, offers, reminders, guidance, replies,
follow-ups) and inbound SMS.

It is configured with `RELAY_TWILIO__ACCOUNT_SID`, `RELAY_TWILIO__AUTH_TOKEN`, and either
`RELAY_TWILIO__MESSAGING_SERVICE_SID` or `RELAY_TWILIO__FROM_NUMBER`. Inbound SMS and status
callbacks also need `RELAY_HTTP__PUBLIC_BASE_URL`.

In Twilio, set:

| Setting | Value |
|---|---|
| A message comes in (HTTP POST) | `https://<public>/webhooks/twilio/sms` |
| Status callback | Set per message by Relay: `https://<public>/webhooks/twilio/sms-status?outbox_id=<id>` |

Register the number with `relay endpoint add --channel sms --provider twilio`.

Inbound requests are checked with `X-Twilio-Signature`, as for voice. Outbound requests use
HTTP Basic with account SID and auth token.

Behaviour:

- Inbound messages are stored in the inbox, idempotent on `MessageSid`, and acknowledged
  with empty TwiML. If storage fails or exceeds 8 s, the webhook answers 503. A message to
  an unrouted number is acknowledged and dropped.
- Twilio's Messages API has no idempotency key, so a send that times out is ambiguous. The
  outbox reconciles by listing messages to the recipient and matching the body. Listing
  stops only at messages created well before the row, and running out of pages counts as
  "unreachable", not "absent".
- Status callbacks are deduplicated on `MessageSid:MessageStatus` and applied
  monotonically. A callback carrying an unexpected `MessageSid` is kept as evidence of a
  duplicate send.

Operational notes:

- On long codes, Twilio's default keyword handling sends its own auto-reply to `YES`. A
  tenant answering a verification prompt with a bare `YES` then receives the carrier's reply
  as well as Relay's. Use a Messaging Service with Advanced Opt-Out and customise or disable
  that reply.
- `STOP` and `HELP` are not forwarded to the webhook unless Advanced Opt-Out is enabled.

Unconfirmed: where queued messages (null `date_sent`) sort in list results (reconciliation
does not filter on date for this reason); the inbound webhook's retry policy; the exact trial
account body prefix (accepted during matching).

## SendGrid (e-mail)

Relay uses SendGrid for outbound e-mail (Mail Send) and inbound e-mail (Inbound Parse).

Configuration:

- Outbound: `RELAY_SENDGRID__API_KEY`, `RELAY_SENDGRID__FROM_EMAIL`, optional
  `RELAY_SENDGRID__API_BASE_URL` (`https://api.eu.sendgrid.com` for EU-regional subusers).
- Inbound: `RELAY_SENDGRID__INBOUND_TOKEN` (at least 32 URL-safe characters), optional
  `RELAY_SENDGRID__INBOUND_PUBLIC_KEY` (base64 DER or PEM P-256 public key of the Inbound
  Parse security policy).

In SendGrid, create an Inbound Parse host whose destination URL is
`https://<public>/webhooks/sendgrid/inbound/<inbound token>`. The token must be unguessable.
Register receiving addresses with `relay endpoint add --channel email --provider sendgrid`.
The API key needs the Mail Send permission.

Authentication:

- Outbound requests use `Authorization: Bearer <api key>`.
- Inbound requests are authenticated by the secret path segment, compared in constant time
  before the body is read. Logs name the route template, never the token. When
  `RELAY_SENDGRID__INBOUND_PUBLIC_KEY` is set, every request must also carry a valid signed
  Inbound Parse signature (ECDSA over the timestamp and the raw body, 300 s freshness), and
  the form is parsed from exactly the verified bytes. An unusable key fails start-up.
- The `From` header is forgeable, so sender authenticity is judged from the SPF and DKIM
  results SendGrid reports. A sender counts as verified only for a DKIM pass aligned with
  the `From` domain, or an SPF pass whose envelope sender aligns with it. The verdict is
  stored with the inbox row. An unverified sender is never resolved to a resident: the
  conversation is treated as an unknown contact (no prompt answers, no resident thread, no
  tools that act for a resident), while safety rules still run and emergencies still page.

Behaviour:

- Inbound bodies over 32 MiB get 413; a single text part over 5 MiB gets 400. An unusable
  message is acknowledged and dropped.
- Field values arrive in the message's own character set, listed per field in `charsets`.
  Fields declared in a charset other than UTF-8 are re-decoded from the raw part bytes in
  that charset (undecodable bytes replaced).
- The recipient is matched against registered endpoints (`envelope.to`, then `to`/`cc`).
- Messages without a `Message-ID` are keyed by a hash of their headers.
- Mail Send has no idempotency key and no way to look up whether a send was accepted
  without paid add-ons, so an ambiguous send is unverifiable. Under the default
  `retry_once` policy it is resent once after the reconcile window and the row is marked
  `duplicate_risk`.
- Without `X-Message-Id` in the response, the receipt id is `outbox:<id>`. The outbox id is
  also passed in `custom_args`.

Unconfirmed: Inbound Parse retry behaviour on non-2xx responses; that `X-Message-Id` is
always returned.

## Paging: PagerDuty and signed webhook

Relay pages on-call contacts for the emergency chain and for direct escalation when no
workflow can be started.

It is configured with `RELAY_PAGING__PAGERDUTY_ROUTING_KEY` and/or
`RELAY_PAGING__WEBHOOK_URL` with `RELAY_PAGING__WEBHOOK_SECRET`. When both are configured, a
page succeeds only if every target accepts it.

PagerDuty Events v2: Relay sends `POST https://events.pagerduty.com/v2/enqueue` with the
routing key, an `event_action`, a `dedup_key`, and for triggers a summary and severity.
Every page about one request is sent under one incident key, so later escalation steps are
de-duplicated into the open incident and do not open parallel ones. Inside PagerDuty,
escalation follows the service's own escalation policy, which replaces Relay's per-contact
chain for that target. When on-call acknowledges an emergency in Relay, an `acknowledge`
event is sent; when the request ends, a `resolve` event. PagerDuty de-duplicates on
`dedup_key`, so ambiguous sends are retried without reconciliation. A 400 response is
permanent; 429 and 5xx are retried.

The signed webhook follows this receiver contract:

- `POST` of a JSON body to the configured URL.
- `X-Relay-Timestamp: <unix seconds>`.
- `X-Relay-Signature: v1=<hex(HMAC-SHA256(secret, timestamp + "." + body))>`. Several `v1=`
  values may be present during secret rotation; accept the request if any of them matches.
- Reject timestamps more than 300 s from the receiver's clock.
- Body fields: `event_action` (`trigger`, `acknowledge` or `resolve`), `dedup_key` (one page
  to one contact), `incident_key` (every page about one request), `severity`, `summary`,
  `details`, `contact`, `request_id`, `ack_url`, `sent_at`.
- Deduplicate on the body's `dedup_key`, because Relay retries ambiguous sends. Acknowledge
  or resolve every step of an incident by `incident_key`.

Unconfirmed: the exact PagerDuty 202 response body (the request's `dedup_key` is used
when absent).

## Buildium (property-management system)

Relay uses Buildium for identity resolution (tenants by phone or e-mail, leases, units,
properties, vendors) and for mirroring requests into the PMS (resident requests and work
orders: create, update, cancel, complete).

It is configured with `RELAY_BUILDIUM__CLIENT_ID`, `RELAY_BUILDIUM__CLIENT_SECRET` and
optionally `RELAY_BUILDIUM__BASE_URL` (`https://apisandbox.buildium.com` for the sandbox).
One credential set serves the whole deployment.

Every request carries the `x-buildium-client-id` and `x-buildium-client-secret` headers.
The API key needs read access to tenants, leases, rentals and vendors, and write access to
resident requests (tasks) and work orders.

Behaviour:

- The client limits itself to the documented 10 concurrent requests and 10 request starts
  per second, per process. Processes sharing one key must divide this budget. A 429 is
  retried; for a POST this is safe because the request was refused and not processed.
- Lists page with `limit`/`offset`. Query strings over 4096 characters are refused before
  sending.
- `PUT` replaces the whole resource, so updates read it first and send every writable
  field.
- Buildium has no idempotency keys. Creates append `[relay:<marker>]` to the description
  and first search recently updated records for that marker, so a retry after a crash
  returns the existing record.
- Cancellation maps to task status `Closed`, since there is no cancelled status. Work-order
  status is not writable, so status, notes and schedule go to the linked resident request.
- Tenant phone lookups filter by the last four digits and match E.164 locally.
- Identity data is cached and refreshed after 12 h. When Buildium is unreachable, stale
  cached data is used and marked stale. Workflow PMS activities retry for up to one hour;
  after that, the request is flagged `pms_sync_failed` and the lifecycle continues.
- Without Buildium, identity comes only from the local cache tables, and requests are
  flagged `pms_not_configured`.

Unconfirmed: how the tenant phone filter treats formatted numbers; whether
`lastupdatedfrom` includes creation (marker searches look back 30 days); the entry-contact id
semantics on work-order updates. Creating a resident request requires a tenant on the
request; requests without one fail validation.

## Temporal

Temporal runs the maintenance-request workflow, which is started by voice tools, the text
responder and the safety escalator, signalled by the inbox router, and updated by the
operator API.

It is configured with `RELAY_TEMPORAL__ADDRESS`, and optionally `NAMESPACE` (`default`),
`TASK_QUEUE` (`relay-maintenance`), `API_KEY` (implies TLS) and `TLS`.

Behaviour:

- The client connects lazily. While Temporal is unreachable, workflow operations raise
  `CapabilityUnavailable` and `/readyz` reports it.
- Workflows are started with `REJECT_DUPLICATE` on the derived request id, and
  `WorkflowAlreadyStarted` maps to "already exists".
- Updates on a closed workflow return "request is no longer active".
- Live snapshot queries time out after 5 s and fall back to the projection.

## OIDC identity provider

The OIDC provider authenticates operator API calls and console sign-in.

It is configured with `RELAY_OIDC__ISSUER` and `RELAY_OIDC__AUDIENCE`, and optionally
`ROLES_CLAIM` (`roles`, dotted path such as `realm_access.roles`), `SUBJECT_NAME_CLAIM`
(`name`), `PORTFOLIOS_CLAIM` (`relay_portfolios`), `ALGORITHMS` (`["RS256","ES256"]`),
`JWKS_CACHE_S` (600), and `CONSOLE_CLIENT_ID` for the console.

Provider setup:

- An API audience whose access tokens carry Relay roles (`viewer`, `operator`, `approver`,
  `on_call`, `admin`) in the roles claim, and the portfolio scope claim (a list of portfolio
  slugs, or `"*"`). Tokens without the portfolio claim are refused, so most issuers need a
  claim mapper added before anyone can sign in.
- For the console, a public client with authorization code + PKCE (S256) and redirect URI
  `https://<public>/console/` and `RELAY_OIDC__CONSOLE_CLIENT_ID` set to its id. Refresh
  tokens are optional; the console requests
  `offline_access` only if the discovery document lists it.

Validation:

- The discovery document's `issuer` must equal the configured issuer exactly.
- JWKS is cached for `JWKS_CACHE_S` and refetched on an unknown `kid` at most every 30 s.
- `none` and HMAC algorithms are refused.
- `iss`, `aud`, `exp` and `nbf` are checked with 30 s leeway.
- Unknown role strings are ignored.

Unconfirmed for each identity provider: whether it issues refresh tokens to public PKCE
clients, accepts an `audience` authorization parameter, allows cross-origin token requests
from the console origin, and places roles in the access token and not only the ID token.

## OpenTelemetry collector

Relay exports traces and metrics over OTLP/HTTP (`<endpoint>/v1/traces`,
`<endpoint>/v1/metrics`). Logs go to stderr.

It is configured with `RELAY_OBSERVABILITY__OTLP_ENDPOINT` (unset disables export) and
`RELAY_OBSERVABILITY__SERVICE_NAME` (`relay`). See [deployment.md](deployment.md#observability).
