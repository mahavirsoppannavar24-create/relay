# Configuration

Relay has three kinds of configuration:

1. **Process configuration:** environment variables read at start-up. They hold
   infrastructure addresses and provider credentials.
2. **Routing data:** portfolios and the numbers and addresses that route to them. Stored in
   PostgreSQL and managed with the `relay` CLI.
3. **Operational policy:** one versioned YAML document per portfolio. Stored in PostgreSQL
   and managed through the CLI or the operator API.

Voice-engine tuning (endpointing, barge-in, pacing, marks, chunking, speculation, call
limits) is not configurable at run time. The code defaults are listed in
[voice-semantics.md](voice-semantics.md#default-parameters).

## Environment variables

Every setting is read from an environment variable prefixed `RELAY_`, with `__` separating
nested sections. Names are case-insensitive. Unknown variables are ignored. The processes do
not read a `.env` file: export the variables or let the deployment inject them.
`.env.example` lists the commonly set variables with empty or default values; the tables
below list all of them. A variable that is set but empty counts as not set, so exporting
`.env.example` unchanged starts the processes with every provider unavailable.

A capability whose variables are missing reports itself unavailable. Run
`relay capabilities` to print the status of each capability and the variables it lacks.
Without `RELAY_DATABASE__URL`, `serve`, `worker`, `migrate` and the administration commands
exit with status 2. `relay capabilities` and `relay policy validate` need no database.

### Core

| Variable | Default | Notes |
|---|---|---|
| `RELAY_ENVIRONMENT` | `development` | Label. In `development`, `dev`, `local` and `test` the OIDC issuer may be a loopback `http://` URL (`localhost`, `127.0.0.1`, `::1`); everywhere else discovery and JWKS must be `https://` |
| `RELAY_DATABASE__URL` | none | PostgreSQL DSN. Required |
| `RELAY_DATABASE__MIN_POOL` / `MAX_POOL` | 1 / 10 | asyncpg pool size per process |
| `RELAY_DATABASE__STATEMENT_TIMEOUT_MS` | 5000 | Set on every pooled connection |
| `RELAY_HTTP__HOST` | `0.0.0.0` | Bind address of `relay serve` |
| `RELAY_HTTP__PORT` | 18100 | |
| `RELAY_HTTP__PUBLIC_BASE_URL` | none | Externally reachable `https://` origin. Webhook signatures are verified against it, and carrier stream URLs and SMS status callbacks are built from it. Required for voice and inbound SMS |
| `RELAY_HTTP__DRAIN_TIMEOUT_S` | 600 | On shutdown, how long active calls may continue |
| `RELAY_TEMPORAL__ADDRESS` | none | `host:port`. Unset disables workflows |
| `RELAY_TEMPORAL__NAMESPACE` | `default` | |
| `RELAY_TEMPORAL__TASK_QUEUE` | `relay-maintenance` | |
| `RELAY_TEMPORAL__API_KEY` | none | Implies TLS |
| `RELAY_TEMPORAL__TLS` | false | |

### Voice

| Variable | Default | Notes |
|---|---|---|
| `RELAY_VOICE__RECOGNIZER` | `deepgram` | `deepgram` or `assemblyai` |
| `RELAY_VOICE__SYNTHESIZER` | `elevenlabs` | `elevenlabs` or `cartesia` |
| `RELAY_VOICE__MAX_CONCURRENT_CALLS` | 50 | Per API replica |
| `RELAY_VOICE__ADMIT_TIMEOUT_S` | 3.0 | Bound on admission inside the carrier webhook |

Voice is available when a carrier, the selected recognizer, the selected synthesizer and the
dialogue model are all configured.

### Providers

| Section | Variables (prefix `RELAY_<SECTION>__`) |
|---|---|
| `TWILIO` | `ACCOUNT_SID`, `AUTH_TOKEN`, `MESSAGING_SERVICE_SID` or `FROM_NUMBER` (SMS), `SHARED_SIGNING_KEYS` (JSON object), `API_BASE_URL` |
| `TELNYX` | `API_KEY`, `PUBLIC_KEY` (base64 Ed25519), `API_BASE_URL`, `SPEAK_VOICE` |
| `DEEPGRAM` | `API_KEY`, `MODEL` (`nova-3`), `LANGUAGE` (`en-US`), `BASE_URL`, `ENDPOINTING_MS` (300), `UTTERANCE_END_MS` (1000; 1000-5000) |
| `ASSEMBLYAI` | `API_KEY`, `SPEECH_MODEL` (`assemblyai-stt-3-7-realtime-agent`), `BASE_URL`, `MIN_TURN_SILENCE_MS`, `MAX_TURN_SILENCE_MS` |
| `ELEVENLABS` | `API_KEY`, `VOICE_ID`, `MODEL_ID` (`eleven_flash_v2_5`), `BASE_URL`, `OUTPUT_SOURCE` (`ulaw_8000` or `pcm_8000`) |
| `CARTESIA` | `API_KEY`, `VOICE_ID`, `MODEL_ID` (`sonic-3`), `API_VERSION` (`2026-08-14`), `BASE_URL` |
| `ANTHROPIC` | `API_KEY`, `VOICE_MODEL`, `TEXT_MODEL`, `CLASSIFY_MODEL`, `SUMMARIZE_MODEL`, `TIMEOUT_S` (30), `FIRST_EVENT_TIMEOUT_S` (10) |
| `SENDGRID` | `API_KEY`, `FROM_EMAIL`, `API_BASE_URL`, `INBOUND_TOKEN` (at least 32 URL-safe characters; refused at start-up otherwise), `INBOUND_PUBLIC_KEY` (verification key of a signed Inbound Parse security policy; optional) |
| `PAGING` | `WEBHOOK_URL`, `WEBHOOK_SECRET`, `PAGERDUTY_ROUTING_KEY` |
| `BUILDIUM` | `CLIENT_ID`, `CLIENT_SECRET`, `BASE_URL` |

What each provider needs on its side is described in [integrations.md](integrations.md).

### Operator authentication

| Variable | Default | Notes |
|---|---|---|
| `RELAY_OIDC__ISSUER` | none | Must equal the discovery document's `issuer` exactly |
| `RELAY_OIDC__AUDIENCE` | none | Expected `aud` of access tokens |
| `RELAY_OIDC__ROLES_CLAIM` | `roles` | Dotted path, e.g. `realm_access.roles` |
| `RELAY_OIDC__SUBJECT_NAME_CLAIM` | `name` | Display name recorded with decisions |
| `RELAY_OIDC__PORTFOLIOS_CLAIM` | `relay_portfolios` | Required in every token: list of slugs or `"*"` |
| `RELAY_OIDC__REQUIRE_PORTFOLIO_SCOPE` | true | `false` only for a single-organisation deployment: tokens without the claim then see every portfolio |
| `RELAY_OIDC__ALGORITHMS` | `["RS256","ES256"]` | JSON list. `none` and HMAC are always refused |
| `RELAY_OIDC__JWKS_CACHE_S` | 600 | |
| `RELAY_OIDC__CONSOLE_CLIENT_ID` | none | Public PKCE client for the console |

Without an issuer and audience, `/v1` answers 503 `capability_unavailable`. `/healthz` and
`/readyz` remain available.

### Observability

| Variable | Default | Notes |
|---|---|---|
| `RELAY_OBSERVABILITY__OTLP_ENDPOINT` | none | OTLP/HTTP endpoint. Unset disables export |
| `RELAY_OBSERVABILITY__SERVICE_NAME` | `relay` | |
| `RELAY_OBSERVABILITY__LOG_LEVEL` | `INFO` | |
| `RELAY_OBSERVABILITY__LOG_JSON` | true | JSON lines to stderr |

## Routing data

```sh
relay portfolio create <slug> --name "<display name>" [--pms buildium]
relay endpoint add --portfolio <slug> --channel voice|sms|email \
                   --address <E.164 number or e-mail> --provider twilio|telnyx|sendgrid
relay endpoint list [--portfolio <slug>]
```

- A slug identifies a portfolio and must match the `metadata.portfolio` of that portfolio's
  policy documents.
- An inbound call, SMS or e-mail is routed by the dialled number or receiving address.
  Traffic to an unregistered address is refused: callers hear "not set up to take calls",
  and messages are acknowledged and dropped.
- `--pms` is recorded but does not select an adapter. The configured Buildium credentials
  serve every portfolio.

Administrative commands accept `--by` to record who made the change (default `cli:<user>`)
and write `audit_log`. Exit codes: 0 success, 1 input rejected, 2 configuration error.

## Policy documents

Policy is operational configuration owned by the operator: who is paged, what counts as an
emergency, approval limits, vendors, scheduling rules and conversation wording. It is a YAML
document with `api_version: relay.policy/v1`. A complete, valid example is in
`examples/policy/portfolio.example.yaml`.

### Lifecycle

```sh
relay policy validate <file>                                     # no database needed
relay policy publish --portfolio <slug> <file> [--activate]      # stores an immutable version
relay policy activate --portfolio <slug> <version>
relay policy list --portfolio <slug>
```

The same operations are available to `admin` principals at
`POST /v1/portfolios/{slug}/policies` (body `application/yaml`, at most 256 KiB, optional
`?activate=true`) and `POST /v1/portfolios/{slug}/policies/{version}/activate`.

- A document is validated in full before it is stored. Violations are reported with their
  paths, and an invalid document is never stored.
- Versions are content-addressed (SHA-256). Publishing an identical document again returns
  the existing version.
- One version per portfolio is active.
- **New maintenance requests pin the version active when they start.** Running requests keep
  their version until they close.
- Conversations (voice and text) read the active version. It is cached per process for 30 s;
  the API process also drops its cache when a `policy` change notification arrives.

### Durations

Durations are written as `90s`, `30m`, `2h`, `1d`, `1h30m`, or as an integer number of
seconds.

### Sections

| Section | Contents |
|---|---|
| `metadata` | `portfolio` (slug), `description` |
| `business_hours` | `timezone` (IANA), `weekly` (`mon`..`sun` lists of `HH:MM-HH:MM`), `holidays` (dates) |
| `properties` | Per-property overrides keyed by PMS reference, e.g. `timezone` |
| `contacts` | Named contacts: `display_name`, `sms`, `email`, `pager` (receives pages) |
| `safety` | `rules`, `guidance`, `on_call_chain`, `emergency_nte_cents` |
| `triage` | `categories` (every issue category), `llm_second_opinion` |
| `sla` | Per severity `acknowledge_within`, `schedule_within`; `escalation_chain` |
| `approval` | `not_to_exceed_cents`, `property_not_to_exceed_cents`, `approvers`, `notify_chain`, `reminder_after` |
| `vendors` | `preferences` (trade to ordered vendor refs), `property_preferences`, `offer_timeout`, `emergency_offer_timeout`, `offer_timeout_in_business_hours` |
| `scheduling` | `windows_to_offer` (1-5), `window_length`, `tenant_response_timeout`, `tenant_reminder_after`, `appointment_reminders` |
| `verification` | `enabled`, `response_timeout`, `on_timeout` (`close` or `escalate`) |
| `conversation` | `organization_name`, `agent_name`, `greeting`, `continuity_window`, `follow_up_on_dropped_call`, `quiet_hours` |

**Safety rules.** Each rule has:

- `id`, `category`, `severity`;
- `phrases`, each a token pattern: `smell*` is a prefix match, and `...` allows a gap of zero
  to three tokens;
- optional `require_all`, a list of further phrases that must all be present as well;
- optional `when.months`, evaluated in the property's local date;
- optional `suppress_on_negation` (off by default), which ignores a match preceded by a
  negation within three tokens. Enable it only for low-severity rules: for a hazard, a false
  negative costs far more than a false page;
- `guidance`, a key into `safety.guidance`.

Guidance has a `voice` and an `sms` text. Both are delivered verbatim. They are the only
safety instructions Relay ever gives, so write them with the care of a published procedure.
The highest-severity matching rule wins.

**Chains.** `on_call_chain`, `sla.escalation_chain` and `approval.notify_chain` are lists of
`{contact, after}`. `after` is the offset from the start of the chain, so the offsets are
cumulative.

**Triage categories.** Every issue category must be present: `plumbing`, `water_leak`,
`flooding`, `electrical`, `electrical_hazard`, `heating`, `cooling`, `appliance`, `gas`,
`fire_smoke`, `carbon_monoxide`, `structural`, `locks_security`, `pest`, `other`. Each has a
`trade`, a `default_severity` (`routine`, `urgent` or `emergency`; acts as a floor), an
`estimated_cost_cents` (used for the approval check before a quote exists) and optionally
`approval_required`.

**Approvers.** Entries are `{role, max_amount_cents?}`. An approval Update is accepted only
from a principal holding a listed role, and only up to that role's maximum (no maximum means
unlimited). Roles are `viewer`, `operator`, `approver`, `on_call` and `admin`.

**Quiet hours.** `conversation.quiet_hours` (`HH:MM-HH:MM` in the property's time zone)
defers non-urgent outbound messages composed by workflow activities until the end of the
window. Urgent messages (emergency, guidance, replies to the tenant's own message) are not
deferred.

**SLA targets.** Per severity, `acknowledge_within` and `schedule_within` start when triage
ends and count elapsed time from the moment the issue was reported (not business hours). A
request is *acknowledged* when an accountable person takes ownership: the on-call
acknowledgement of an emergency, a vendor accepting the job, or an operator assigning a
vendor. It is *scheduled* when a visit window is confirmed. When severity rises, open clocks
move to the stricter target; a failed verification restarts the schedule clock. A missed
target sets the flag `sla_acknowledge_breached` or `sla_schedule_breached`, adds an
`sla_breached` timeline entry and walks `sla.escalation_chain` from the breach instant,
honouring each step's `after`, until the target is met (a late meeting is recorded as
`sla_met_late`). Escalation messages are urgent for urgent and emergency requests and page
for emergencies. The first entry of `sla.escalation_chain` is also the contact for operator
attention (manual vendor assignment, scheduling timeouts, callback requests).

## Example: minimal local configuration

```sh
export RELAY_DATABASE__URL=postgresql://postgres@127.0.0.1:5432/relay_dev
export RELAY_TEMPORAL__ADDRESS=127.0.0.1:7233        # optional
uv run relay migrate
uv run relay portfolio create example-portfolio --name "Example Property Management"
uv run relay policy publish --portfolio example-portfolio --activate \
    examples/policy/portfolio.example.yaml
uv run relay capabilities
```
