# Architecture

This document describes how Relay is built: the processes, the components inside them, how
data moves between them, the state machines that carry the hard parts, and the trade-offs
behind them. The precise semantics of a live call (turn-taking, interruption, what counts as
heard, tool commits) are in [voice-semantics.md](voice-semantics.md).

## Contents

- [Processes](#processes)
- [Components](#components)
- [Data model](#data-model)
- [Flow: an inbound call](#flow-an-inbound-call)
- [Flow: an inbound text message](#flow-an-inbound-text-message)
- [The maintenance-request workflow](#the-maintenance-request-workflow)
- [Outbound delivery: the outbox](#outbound-delivery-the-outbox)
- [Safety handling](#safety-handling)
- [Operator API and console](#operator-api-and-console)
- [Decisions and trade-offs](#decisions-and-trade-offs)
- [Failure model and guarantees](#failure-model-and-guarantees)
- [Limitations](#limitations)

## Processes

Both processes run from one image and one codebase. The command selects the role.

```mermaid
flowchart TB
    subgraph API["relay serve: API process, port 18100"]
        direction TB
        tw_routes["Twilio voice webhook, status callback, Media Streams WebSocket"]
        tx_routes["Telnyx Call Control webhook, media WebSocket"]
        host["VoiceCallHost: admission, persistence, follow-ups"]
        vs["VoiceSession: one task tree per call"]
        mhooks["Twilio SMS + status webhooks, SendGrid Inbound Parse"]
        oapi["Operator API /v1, /v1/stream SSE, /console"]
        listen["LISTEN relay_changes"]
        tw_routes --> host
        tx_routes --> host
        host --> vs
    end

    subgraph WRK["relay worker"]
        direction TB
        temporal_loop["temporal: workflow + activities"]
        outbox_loop["outbox: dispatcher"]
        inbox_loop["inbox: router"]
        summaries["summaries: rolling summaries"]
        reaper["reaper: orphaned call sessions"]
    end

    PG[("PostgreSQL")]
    T[("Temporal")]

    host --> PG
    mhooks --> PG
    oapi --> PG
    oapi --> T
    vs -. "agent tools" .-> T
    listen --> PG
    temporal_loop <--> T
    temporal_loop --> PG
    outbox_loop --> PG
    inbox_loop --> PG
    inbox_loop --> T
    summaries --> PG
    reaper --> PG
```

**API process (`relay serve`).** Hosts carrier webhooks and media WebSockets, the voice
engine for every live call on this replica, the messaging webhooks, the operator API, the SSE
change stream and the static console. Live call state exists only in this process's memory.
A carrier keeps a call's media WebSocket on the replica that accepted it. On shutdown the
server stops admitting calls and waits up to `RELAY_HTTP__DRAIN_TIMEOUT_S` for active calls
before uvicorn closes connections. This drain runs in a uvicorn server subclass
(`DrainingServer`) because uvicorn closes WebSockets before it runs the ASGI lifespan
shutdown.

**Worker process (`relay worker`).** One supervisor runs every background loop in a single
`TaskGroup`. A loop that fails, or returns while the process is not stopping, is restarted
after exponential backoff with jitter. The backoff resets once the loop has stayed up for two
minutes. Every loop is safe to run on several replicas at once: Temporal distributes
workflow and activity tasks, and the database loops claim rows with `FOR UPDATE SKIP LOCKED`
and leases.

| Loop | Runs when | Work |
|---|---|---|
| `temporal` | `RELAY_TEMPORAL__ADDRESS` set | Temporal worker for the maintenance workflow and its activities |
| `outbox` | at least one deliverer configured | `OutboxDispatcher`: send, retry, reconcile |
| `inbox` | always | `InboxProcessor`: route inbound SMS and e-mail |
| `summaries` | dialogue model configured | refresh rolling conversation summaries every 60 s |
| `reaper` | always | close call sessions left open by a crashed API replica; send the dropped-call follow-up |

**Composition.** `relay.app.wiring` builds every component from `Settings`. When a
capability's configuration is missing, its component is replaced by an explicit unavailable
object (`UnavailableWorkflowGateway`, `UnavailableDialogueModel`) that raises
`CapabilityUnavailable` naming the missing variables. No component is replaced by a
simulation. The database is the only hard requirement. The Temporal client is created lazily,
so the API keeps accepting calls and messages while Temporal is unreachable.

## Components

| Package | Responsibility |
|---|---|
| `relay.realtime.session` | The voice engine: controller (turn FSM), endpointing, barge-in classification, response scopes, pacer, mark ledger, commit group, session history |
| `relay.realtime.transports` | `MediaTransport` for Twilio Media Streams and Telnyx Call Control streaming; admission (TwiML, Telnyx `answer`); carrier REST hangup; Telnyx frame re-sequencing |
| `relay.realtime.speech` | `SpeechRecognizer` (Deepgram, AssemblyAI) and `SpeechSynthesizer` (ElevenLabs, Cartesia) over WebSockets |
| `relay.realtime.audio` | 8 kHz mu-law end to end, G.711 codec, 20 ms frame assembly |
| `relay.dialogue` | Provider-neutral messages, tool specs with effect (`read_only` / `side_effecting`), history validation; the Anthropic Messages streaming adapter |
| `relay.agent` | Tools the model may call, the text responder, system prompts, the classifier (second opinion) and the summarizer |
| `relay.conversations` | Identity resolution, the event store, context assembly, the prompt-reply grammar, the inbox router, the voice call host, safety escalation |
| `relay.workflows` | Workflow contracts (signals, Updates, query), the maintenance workflow, its activities, the Temporal gateway |
| `relay.integrations` | Outbox dispatcher and deliverers (Twilio SMS, SendGrid, paging); Buildium PMS; signature verification; shared HTTP error classification |
| `relay.policy` | Policy schema and validation, safety rule matching, business-hours calendar, versioned policy store |
| `relay.storage` | asyncpg pool, migrations, and the shared write paths that must run inside a caller's transaction (outbox enqueue, inbox record, dedupe, idempotency, change notification) |
| `relay.app` | API and worker processes, operator API, OIDC verification, SSE, telemetry |

The voice engine has no database or workflow dependency. Its only outward channel is a
stream of `SessionEvent`s delivered to a `SessionObserver`, which the call host implements by
writing conversation events and triggering safety escalation. This keeps the engine testable
on a virtual clock with scripted doubles.

## Data model

Plain SQL migrations live in `src/relay/storage/migrations`. They are forward-only, each is
applied in its own transaction and checksummed, and they are serialised across concurrent
runners by an advisory lock. The API and worker are meant to connect as a runtime role that
owns no table (`relay migrate --runtime-role`; see [deployment.md](deployment.md#migrations)),
so the application cannot disable the append-only triggers.

| Table | Role | Key invariants |
|---|---|---|
| `portfolios` | One operator's portfolio | Slug pattern; policy `metadata.portfolio` must equal the slug |
| `channel_endpoints` | Inbound numbers/addresses to portfolio | PK `(channel, address)` |
| `policy_versions` | Immutable published policy documents | `(portfolio, sha256)` unique; at most one active (partial unique index) |
| `parties`, `contact_points`, `occupancies` | Identity cache of the PMS | `UNIQUE(portfolio, external_ref)`; `refreshed_at` drives re-query |
| `conversations` | One thread per party, or per unresolved origin address | `last_seq` counter |
| `conversation_events` | Append-only log | PK `(conversation_id, seq)`, gap-free; `event_id` unique; UPDATE/DELETE/TRUNCATE rejected by triggers |
| `call_sessions` | One row per carrier call | `UNIQUE(carrier, carrier_call_id)` |
| `inbound_messages` | Transactional inbox for SMS/e-mail | `UNIQUE(provider, provider_message_id)`; lease columns; `sender_verified` / `sender_auth` for e-mail |
| `inbound_dedupe` | At-most-once processing of other callbacks | PK `(provider, event_key)` |
| `outbox` | Outbound SMS / e-mail / page | `UNIQUE idempotency_key`; status machine with `unknown`; `unknown_since`, `duplicate_risk` |
| `idempotency_keys` | Operator `Idempotency-Key`, PMS create guards | `(scope, key)`; request hash conflict detection; lock with expiry |
| `pending_prompts` | Questions awaiting a text reply | Unique idempotency key; open index by party |
| `maintenance_requests` | Projection of workflow state | Written only by workflow activities; open-by-unit index |
| `request_timeline` | Projection timeline | PK `(request_id, entry_id)` with deterministic entry ids |
| `decisions` | Every human decision with actor identity | `command_id` unique; UPDATE/DELETE/TRUNCATE rejected by triggers |
| `vendor_offers` | Offers sent to vendors | `UNIQUE(request, vendor, round)`; open-by-code index |
| `audit_log` | Operator API and CLI administration | UPDATE/DELETE/TRUNCATE rejected by triggers |

**Sequence allocation.** An appender locks the conversation row, filters out `event_id`s
that already exist, advances `last_seq` by `n` and inserts rows `last_seq-n+1 .. last_seq`,
all in one transaction. The row lock serialises appenders per conversation, and the counter
and the rows commit together, so the sequence has no gaps. The existence check runs after the
lock is taken. Under READ COMMITTED, a concurrent appender of the same `event_id` that
committed first is visible to it, and the second appender returns the stored event instead
of failing on the unique index. Producers derive event ids wherever a retry is possible
(inbox re-delivery, observer replay, reaper), so every retry path converges on the same rows.

## Flow: an inbound call

```mermaid
sequenceDiagram
    autonumber
    participant C as Carrier
    participant R as Carrier routes
    participant H as VoiceCallHost
    participant E as VoiceSession
    participant P as Providers (STT, TTS, LLM)
    participant DB as PostgreSQL

    C->>R: voice webhook (signed)
    R->>R: verify signature against RELAY_HTTP__PUBLIC_BASE_URL
    R->>H: admit(IncomingCall) within RELAY_VOICE__ADMIT_TIMEOUT_S
    H->>DB: endpoint -> portfolio, capability, concurrency, insert call_sessions
    H-->>R: CallAdmission(stream parameters = call session id)
    R-->>C: TwiML Connect/Stream, or Telnyx answer with stream_url
    C->>R: media WebSocket (signed handshake)
    R->>H: run_call(MediaTransport)
    H->>DB: identity, open_or_continue conversation, context, active policy
    H->>E: run(deps, context, config)
    loop each turn
        C->>E: inbound audio, marks, DTMF
        E->>P: audio to STT, text to LLM, LLM deltas to TTS
        E->>C: paced 20 ms frames, marks, clear
        E-->>H: SessionEvents (user/assistant turns, tools, safety, latency)
        H->>DB: conversation events (derived ids)
    end
    E-->>H: CallDisconnected
    H->>DB: close call_sessions, call.ended, follow-up SMS into outbox if dropped
```

Admission runs inside the carrier's webhook timeout and is bounded by
`RELAY_VOICE__ADMIT_TIMEOUT_S`. If admission is too slow, the caller hears a spoken rejection
rather than silence. Only the call session id travels to the media stream as a parameter, and
no personal data does. For Twilio, the caller and dialled numbers are read from the
`call_sessions` row written at admission, because the `start` frame does not carry them.

Rejections use honest wording that the carrier speaks before hanging up. This applies to an
unknown dialled number, voice unavailable for lack of configuration, the per-replica
concurrency limit, or a draining replica. The concurrency limit counts this replica's active
calls plus sessions admitted in the last 30 seconds that have not connected yet.

When the call ends, the host closes the session row with its metrics and appends
`call.ended`. It enqueues one follow-up SMS when the call dropped (`transport_lost`), ended
because a provider failed, or reached the maximum call duration, and the policy enables
`follow_up_on_dropped_call`. The SMS
key is `derive_key("followup", call_session_id)`. The reaper uses the same key for sessions
whose host died, so a call gets at most one follow-up.

## Flow: an inbound text message

```mermaid
sequenceDiagram
    autonumber
    participant Prov as Twilio SMS / SendGrid
    participant W as Webhook route
    participant DB as PostgreSQL
    participant IR as Inbox router (worker)
    participant WF as Maintenance workflow
    participant M as Text responder (model + tools)

    Prov->>W: inbound message (signed / secret path)
    W->>DB: insert inbound_messages ON CONFLICT DO NOTHING
    W-->>Prov: 2xx (or 503 if not recorded)
    IR->>DB: claim emergencies first, then rows (SKIP LOCKED, lease, per-sender FIFO)
    IR->>DB: portfolio, identity, conversation, append message.received
    IR->>IR: deterministic safety rules
    alt emergency
        IR->>DB: escalation (report or page) + guidance reply in one transaction
    else reply to an open prompt
        IR->>DB: resolve pending_prompts (first resolver wins)
        IR->>WF: signal with id derived from the inbox row
    else conversation
        IR->>M: respond(trigger event)
        M->>DB: one reply into outbox, key derive_key("reply", event_id)
    end
    IR->>DB: mark inbox row done
```

The webhook does one short transaction and acknowledges. Routing happens later, so the
provider's timeout is met regardless of how healthy downstream systems are. If the message
could not be recorded, the webhook answers 503, so the provider's retry or fallback URL gets
another chance. It never acknowledges a message it has not stored.

Messages from one sender are processed in arrival order. A row is not claimable while an
earlier row from the same sender is pending or leased. This keeps "1" followed by
"actually 2" in order, at the cost of head-of-line blocking per sender. Safety is exempt:
before each regular claim the router screens the most recent ready rows (up to 100) with the
deterministic rules and claims matches regardless of sender order, so an emergency is never
queued behind a reply that is in backoff. A batch holds at most one row per sender and its
rows are routed concurrently (`batch_size`, capped at half the database pool). Completion and
failure are fenced on the lease owner and attempt number, so a worker cannot overwrite a newer
attempt with a stale result. A failed routing attempt is retried with exponential backoff
(2 s base, 10 min cap) up to eight attempts, then the row goes `dead`. `InvalidInput` and
`NotFound` are permanent at once.

**Reply grammar for prompts.** Workflow activities issue prompts: slot offers to tenants,
vendor offers with a four-digit code, completion checks and verification questions. Text
replies are parsed deterministically:

| Reply | Meaning |
|---|---|
| `2`, `option 2`, `#2` | Choose option 2 of the party's latest prompt |
| `YES 4821 1 3` / `NO 4821 [note]` | Accept (proposing windows 1 and 3) or decline vendor offer 4821 |
| `DONE 4821 [note]` | Report job 4821 complete |
| `YES` / `NO` (whole message, or followed by punctuation and a note) | Answer the latest verification question |

A reply that is clearly meant for a prompt but cannot be applied (wrong code, option out of
range) gets a clarification rather than a guess. "no hot water" is not a verification
answer: a bare `no` must stand alone or be followed by punctuation. The prompt row stores the
signal it produced, so a re-delivered message replays the identical signal id, which the
workflow deduplicates.

**Conversation continuity.** `open_or_continue` picks the party's open conversation if its
last event is within the policy `continuity_window`. For a caller who cannot be identified, it
picks the conversation opened from the same origin address. A caller who drops off a call
and then texts continues the same thread. The context the model sees is assembled from the
rolling summary, the events after the summary point (assistant turns contribute only their
heard text), the party's open requests and open prompts, trimmed to a token budget. The
result always satisfies the history validator: messages alternate, tool calls are paired with
results, and results come first.

## The maintenance-request workflow

One Temporal workflow per request, id `maintenance-request/<request_id>`. All durable state
is one `RequestState` dataclass. The run method is a loop of re-entrant steps. Each step
examines the current phase, performs at most one group of activities or one wait, and
returns. Every deadline is stored as an absolute instant, so a step can be resumed after
continue-as-new by running it again.

```mermaid
stateDiagram-v2
    [*] --> triage
    triage --> emergency: severity = emergency
    triage --> dedupe: otherwise
    emergency --> dedupe: acknowledge_emergency (authorises emergency NTE)
    dedupe --> merged: open request for same unit and job, at least as severe
    dedupe --> pms_request
    pms_request --> approval_check
    approval_check --> approval: amount above authorised limit, or category requires approval
    approval_check --> sourcing
    approval --> sourcing: approved
    approval --> rejected: rejected
    sourcing --> sourcing: declined or timed out, next vendor
    sourcing --> manual: candidates exhausted
    manual --> work_order: assign_vendor
    sourcing --> approval_check: accepted with quote above limit
    sourcing --> work_order: accepted
    work_order --> scheduling
    work_order --> scheduled: manual assignment with window
    scheduling --> scheduled: tenant chose a window
    scheduled --> scheduling: reschedule
    scheduled --> verification: completion reported
    verification --> closing: tenant confirms, or timeout with on_timeout = close
    verification --> sourcing: tenant says not fixed (same vendor offered first)
    closing --> closed
    merged --> [*]
    rejected --> [*]
    closed --> [*]
    note right of sourcing: cancel at any non-terminal phase runs compensation, then cancelled
```

**Inputs.** Facts from parties arrive as signals: `tenant_message`, `contractor_response`,
`slot_selected`, `completion_reported`, `verification_response`. They are buffered in state
with their ids deduplicated, including across continue-as-new. Commands from authorised
humans arrive as Updates: `decide_approval`, `acknowledge_emergency`, `cancel`, `reschedule`,
`assign_vendor`. A validator rejects an Update synchronously, without touching state, when
the actor lacks the role, an approver's limit is exceeded, or the stage does not allow the
command. The Update id is the API's `command_id`. Temporal deduplicates Update ids within a
run, and `command_results` in state extends that across continue-as-new. Every accepted
decision is persisted to `decisions` by an activity, with the actor's identity and roles. The
query `snapshot` returns stage, severity, pending actions, vendor, schedule and flags.

**Triage.** Deterministic policy rules come first, evaluated against the property's local
date so seasonal rules apply. The result is merged with the `SafetyPrecheck` that the voice or
text path attached when it detected a hazard. The category's default severity is a floor.
When `triage.llm_second_opinion` is enabled, the classifier activity runs with two attempts
and a 20 s timeout. It can supply a category when no rule and no hint did, and it can raise
severity. It can never lower severity. If the classifier is unavailable, the request is
flagged and deterministic triage stands.

**Emergency.** The on-call chain is paged step by step (`after` offsets from the start of
the chain) until someone acknowledges. Tenant guidance by SMS is sent unless the reporting
channel already delivered it. Acknowledgement authorises spend up to
`safety.emergency_nte_cents`. An emergency skips the category approval rule, but not the
amount limit.

**Duplicate detection.** An activity takes `pg_advisory_xact_lock` on
`(portfolio, unit)`, registers the request, and looks for another open, registered request
for the same unit whose category or trade matches and whose severity is at least as high. Two
concurrent reports therefore yield exactly one open request. A more severe report is never
merged into a less severe one. The duplicate is merged by signalling the original workflow
with the report text. If that workflow closed in the meantime, the new request continues on
its own.

**Approval.** Required when the amount (the estimate, or the vendor's quote after
acceptance) exceeds the authorised limit (the per-property or default not-to-exceed, or an
earlier approval), or when the category is `approval_required`. Contacts in the notify chain
are messaged on their offsets, and reminders follow every `reminder_after`, at most six. A
request is never auto-approved. An approver may approve a lower amount, and the approved
amount becomes the authorised limit.

**Sourcing.** Vendors come from the trade's preference list, with per-property overrides.
Each gets an SMS offer carrying a code and the proposed windows. The offer deadline is
business-hours aware unless the request is an emergency. A decline or timeout withdraws the
offer and moves to the next vendor. When the list is exhausted, operators are notified and the
request waits for `assign_vendor`. A vendor may accept with a quote. If the quote exceeds the
authorised limit, approval runs again before the work order is created.

**Scheduling and visit.** The tenant is offered the windows the vendor proposed that are
still in the future, or windows computed from business hours. A reminder is sent at
`tenant_reminder_after`. Operators are notified at `tenant_response_timeout`, and the
request does not close on its own. Appointment reminders go to tenant and vendor at the
policy offsets. After the window ends, the vendor is asked to report completion
(`DONE <code>`).

**Verification and close-out.** If verification is enabled, the tenant is asked whether the
problem is fixed. `NO` re-opens sourcing in a new round, offering the previous vendor first.
On timeout the policy either closes the request or escalates to operators. Closing marks PMS
records completed and notifies the tenant.

**Cancellation.** The `cancel` Update records the command, and the main loop runs the
compensation stack once. It withdraws the open offer and prompts, cancels PMS records
(newest first), and notifies the booked vendor and, optionally, the tenant. The Update
returns only when the workflow reaches a terminal stage, and it reports `superseded` if the
request reached another terminal stage first.

**Activities and idempotency.** Every activity is safe to execute more than once with the
same input:

- Outbound messages enter the outbox in the activity's transaction with key
  `derive_key(kind, workflow_id, step, recipient, attempt)`. Non-urgent messages composed
  during policy quiet hours are deferred to the end of quiet hours.
- Projections are whole-row upserts guarded by workflow time. Timeline rows carry
  deterministic `entry_id`s.
- Decisions are keyed by `command_id`.
- Prompt and offer ids are UUIDv5 values derived from their idempotency keys.
- PMS creates are guarded by an `idempotency_keys` row (scope `pms`). The same key is passed
  to the adapter as a marker embedded in the PMS record, so a crash between "created at the
  PMS" and "recorded locally" is resolved by the adapter's marker search.

PMS mirroring is not on the critical path of the repair. PMS activities retry with backoff
for up to one hour. After that the lifecycle continues and the request is flagged
`pms_sync_failed`. Without a configured PMS the request is flagged `pms_not_configured`.

**Determinism and history size.** Workflow code reads time only from `workflow.now()` and
uses a policy version pinned at start, loaded by an activity. The workflow continues as new
once history reaches a threshold or the server suggests it, carrying state through the
workflow's own payload converter. Changes to workflow code after release must be guarded with
`workflow.patched`.

**Projections.** The operator API reads `maintenance_requests`, `request_timeline` and
`decisions`. Only workflow activities write them, so each fact has a single writer. Detail
views query the live workflow, with a 5 s timeout, and fall back to the projection when the
workflow is closed or unreachable.

## Outbound delivery: the outbox

Producers (workflow activities, the text responder, the safety escalator, the voice host)
insert outbox rows inside their own transaction with a derived idempotency key
(`ON CONFLICT (idempotency_key) DO NOTHING`). The dispatcher in the worker delivers them.

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> in_flight: claim (SKIP LOCKED, lease, attempts + 1)
    in_flight --> sent: provider accepted
    in_flight --> pending: retryable error (backoff)
    in_flight --> dead: permanent error, or attempts exhausted
    in_flight --> unknown: ambiguous outcome, or lease expired
    unknown --> sent: provider has a record
    unknown --> pending: absence confirmed after window, or provider dedupes resends
    unknown --> dead: unverifiable and policy forbids resend, or unreachable for window
    sent --> delivered: status callback
    sent --> failed: status callback (undelivered / failed)
```

- **No concurrent double send.** A claim moves a row to `in_flight` with a lease in the same
  statement that selects it with `FOR UPDATE SKIP LOCKED`.
- **Fencing.** `(lease_owner, attempts)` is the fencing token. A completion whose token no
  longer matches changes nothing. The one exception is a positive receipt for a row still
  `unknown`: proof of acceptance resolves the ambiguity regardless of who observed it.
- **Ambiguity is never resolved by guessing.** The shared HTTP client classifies each
  failure. A request that was never sent (connect error) is retryable and not ambiguous. A
  request that may have been processed (write/read timeout, reset mid-exchange, 502/504 on a
  non-idempotent method) is ambiguous. Ambiguous sends go to `unknown`. For providers that
  deduplicate resends (paging on `dedup_key`) the row is simply retried. Otherwise the
  dispatcher asks the provider (`find_previous_delivery`). It concludes "not sent" only after
  the provider has shown no record for `reconcile_window_s` (900 s by default). The window is
  measured from `unknown_since` and is longer than the lease, so a slow attempt cannot land
  after absence was concluded. When the provider has no lookup (SendGrid), the `unverifiable`
  policy decides: `retry_once` (the default) resends once and sets `duplicate_risk`, and a
  second ambiguity on that row goes to `dead`; `dead` surfaces the row to operators at once.
- **Status callbacks.** Twilio SMS callbacks carry the outbox id in the callback URL. They
  are deduplicated on `MessageSid:MessageStatus` and applied monotonically.

## Safety handling

The same deterministic evaluator (`relay.policy.safety`) runs on every committed caller
utterance, every inbound text and in workflow triage, so a hazard is recognised the same way
on every channel. Phrases match normalised tokens. `smell*` is a prefix match. `...` is a gap
of zero to three tokens. Optional negation suppression looks three tokens back, and
`when.months` restricts a rule to certain months.

```mermaid
flowchart LR
    u["Committed utterance / inbound text"] --> rules["Policy safety rules"]
    rules -- "no match" --> model["Dialogue model"]
    rules -- "emergency" --> g["Guidance from policy<br/>spoken verbatim, uninterruptible (voice)<br/>sent by SMS/e-mail (text)"]
    rules -- "emergency" --> esc["SafetyEscalator"]
    esc -- "caller resolved to a unit,<br/>workflow service configured" --> wf["Start workflow with SafetyPrecheck<br/>or follow up the open incident"]
    esc -- "unresolved caller, no workflow<br/>service, or report failed" --> page["Page first on-call contact directly<br/>(pager + SMS/e-mail, dedup per incident)"]
    wf --> chain["Emergency phase: page on-call chain<br/>with escalation offsets until acknowledged"]
```

Deduplication is scoped to an *incident*, not to the conversation thread, because a thread
can outlive a whole request lifecycle:

- **Caller resolved to a unit.** An incident is a maintenance request. The candidate request
  ids for one conversation and rule are derived in sequence. The escalator takes the first
  candidate whose request is not terminal. No request yet: the workflow is started and its
  emergency path pages the on-call chain. An open request (or a merged request whose
  surviving request is open): the detection is a follow-up, signalled to that workflow as a
  tenant message, and no second request starts. A closed request: the next candidate opens a
  new request, which pages again. `report_issue` from the dialogue agent walks the same ids,
  so whichever path starts first owns the incident.
- **Unresolved caller, or no workflow service.** There is no request lifecycle to bound the
  incident, so it is bounded in time: detections of one rule within `repeat_page_after`
  (30 minutes) of the incident's first detection share one page. A different rule is always
  a different incident.

Every outbox key (page, staff SMS or e-mail, guidance) and the PagerDuty `dedup_key` derive
from the incident key. A direct page goes to the first on-call contact's pager and also to
the contact's SMS (or e-mail), as the workflow's own pages do. If starting the workflow
fails, the escalator pages directly, sends the guidance and records a `handoff.requested`
event marking the report as owed. A worker sweep (every 30 s) rebuilds the detection from the
conversation log and reports again until a `request.linked` event caused by that detection
exists, so a Temporal outage delays the request but never loses it. On text channels the
escalator sends the guidance immediately itself rather than leaving it to the workflow, so
the reply does not depend on Temporal being up. Everything the escalator writes (outbox rows
and conversation events) commits in one transaction with derived keys. The assistant never
instructs hazardous work: guidance text comes only from policy.

## Operator API and console

JSON over HTTP under `/v1`. The OpenAPI document is produced by `relay openapi`.

| Endpoint | Roles |
|---|---|
| `GET /v1/capabilities`, `GET /v1/portfolios` | any Relay role |
| `GET /v1/requests` (filters: `stage`, `severity`, `unit`, `portfolio`, `open`, `cursor`, `limit`) | any |
| `GET /v1/requests/{id}`, `/timeline`, `/decisions` | any |
| `POST /v1/requests/{id}/approval` | `approver`, `admin` |
| `POST /v1/requests/{id}/emergency-ack` | `on_call`, `operator` |
| `POST /v1/requests/{id}/cancel`, `/reschedule`, `/assign-vendor` | `operator` |
| `GET /v1/conversations/{id}/events?after_seq=` | any |
| `GET /v1/calls/active` | any |
| `GET /v1/portfolios/{slug}/policies` | any |
| `POST /v1/portfolios/{slug}/policies` (body `application/yaml`, `?activate=`), `POST .../policies/{version}/activate` | `admin` |
| `GET /v1/handoffs` (conversations waiting for staff follow-up; paginated) | any |
| `GET /v1/delivery/undeliverable` (outbox rows whose channel has no deliverer) | any |
| `GET /v1/stream` (SSE) | any |
| `GET /healthz`, `GET /readyz` | unauthenticated |

Authorisation has two layers. The API gate checks the roles above. The workflow validator
then checks its own rules: approvals against the policy's `approvers` (role and
`max_amount_cents`); acknowledgement for `on_call`, `operator` or `admin`; cancel, reschedule
and assign for `operator` or `admin`. A command must pass both.

Every command requires an `Idempotency-Key` header (1-128 characters of `A-Z a-z 0-9 . _ : -`).
The key is scoped to the action and target and turned into the workflow's `command_id`. A
retry with the same key and body returns the stored response with `Idempotent-Replayed: true`.
A concurrent retry gets 409. A command the workflow rejects returns 409 `command_rejected`.
Every command, accepted or not, writes `audit_log` with the actor's identity and roles.

Portfolio scope fails closed. A token must carry the claim named by
`RELAY_OIDC__PORTFOLIOS_CLAIM` (default `relay_portfolios`). The claim holds a list of slugs,
a space-separated string, or `"*"`. Reads, commands and stream events are limited to the
listed portfolios, and only an explicit `"*"` grants all of them. A token without the claim
is refused with 403. A claim of the wrong type, or an empty list, grants nothing. The
enforcement mode is reported by `GET /v1/capabilities`.

**Change stream.** Writers call `pg_notify('relay_changes', ...)` on commit, and the API
listens. `GET /v1/stream` turns notifications into SSE events named `request`,
`conversation`, `call`, `outbox` and `policy`. These are hints: the client re-reads the
entity through the API. Loss is signalled, never silent:

- A subscriber whose bounded queue (256) overflows gets a single `resync`.
- After the LISTEN connection is lost and re-established, every subscriber gets `resync`.
- A `heartbeat` is sent every 15 s.
- The stream ends with `expired` when the token expires and with `shutdown` on server stop.

The stream authenticates with the `Authorization` header only, so browsers read it with
`fetch` streaming rather than `EventSource`. A replica accepts at most 500 subscribers.

**Console.** Static vanilla JS at `/console`, with no build step and no third-party code. It
signs in with the OIDC authorization code flow with PKCE (public client
`RELAY_OIDC__CONSOLE_CLIENT_ID`) and keeps tokens in memory only. Screens: attention
(conversations waiting for staff follow-up and undeliverable messages), request queue,
request detail (timeline, decisions, live state, commands), active calls, conversation
transcript (heard versus generated text), policies (admins) and capabilities. Every command
asks for confirmation and sends an `Idempotency-Key`. Role-based hiding of controls is
cosmetic. The API is the authority.

## Decisions and trade-offs

| Decision | Alternative considered | Reason |
|---|---|---|
| Own voice orchestration on raw carrier media streams | Managed voice-agent platforms; carrier-side speech features | Interruption order, spoken-truth reconciliation and tool commit semantics need control of every buffer between the model and the caller's ear |
| A single controller task owns turn state; inputs are inbox messages; time-based conditions are deadlines | Flags shared across tasks; timer tasks | Determinism: on a virtual-time loop the FSM is a pure function of its inputs, so interruption races are reproducible tests. Cost: one queue hop per event |
| Conservative mark reconciliation with lead-bounded pacing | Estimating playout from local clocks | Carriers echo flushed and played marks identically. Clock estimation can over-report under jitter. Under-reporting by roughly one mark interval is the accepted cost |
| Side-effecting tools in a session-scoped commit group with derived keys | Cancelling all tools with the response | Barge-in cannot leave a half-created request, and retries cannot create two |
| Deterministic safety before the model; the model may only raise severity | Model-led triage | Paging and guidance must not depend on model availability or judgement |
| Temporal Updates for human commands, signals for party facts | Signals for everything | Validators reject illegal or unauthorised commands synchronously, the API returns the outcome, and Update ids give idempotency |
| Policy version pinned per workflow | Workflows read the active policy | Activating a new version changes new requests only; a running request's rules do not shift under it |
| Transactional inbox for SMS/e-mail | Routing inside the webhook | Provider timeouts are met regardless of downstream health; routing is retryable and keyed |
| Outbox `unknown` state with reconciliation | Retrying on timeout | Twilio Messaging and SendGrid Mail Send have no idempotency keys; a blind retry is a duplicate message |
| Telnyx streams with `enable_reconnect=false` | Allow media reconnect | A reconnect would resume mid-turn with unknown carrier buffer state; continuity after a drop is by SMS with full context |
| Projections written only by activities | API writes projections | One writer per fact; the API mutates only through Updates |
| PostgreSQL LISTEN/NOTIFY for live views | Message broker | Notifications are hints with signalled loss; no additional infrastructure |
| 8 kHz mu-law end to end | Higher-rate internal audio with transcoding | Every provider is configured for the carrier codec, so the hot path does no transcoding |
| Continuity for unresolved contacts keyed by origin address | New thread per channel | An unknown caller who drops and texts continues the same conversation |
| Vendor offers carry proposed windows in one reply (`YES 4821 1 3`) | Vendor calendar integration | Tenant scheduling without vendor calendar access |

## Failure model and guarantees

| Failure | Behaviour | Guarantee |
|---|---|---|
| API replica dies mid-call | Call drops. The reaper closes sessions with no `ended_at` older than max call duration + 15 min and sends the follow-up | Conversation events up to the last persisted one survive. At most one follow-up SMS per call (shared key) |
| Worker dies mid-activity | Temporal retries the activity | Derived keys and outbox uniqueness: each message is enqueued once; PMS creates are guarded by idempotency rows and PMS-side markers |
| Outbound send times out | Row goes `unknown`; reconciled through status callback or provider lookup before any resend | No resend without evidence of absence, except one marked `duplicate_risk` resend for unverifiable providers under `retry_once` |
| Provider webhook re-delivered | Inbox unique key / `inbound_dedupe` | Each inbound message is recorded once; routing steps are keyed by the inbox id |
| Inbox processing crashes | Lease expires, row re-claimed | Every routing step converges on the same rows and signals |
| PMS down | Identity uses cached data flagged stale; PMS activities retry for up to one hour, then flag and continue | The lifecycle is not blocked by the PMS |
| Temporal unreachable | Gateway raises `CapabilityUnavailable` per call; `/readyz` reports it; prompt-answer signals stay in the inbox and retry | Emergencies are still paged directly by the escalator |
| Dialogue model unavailable | Voice: fallback line, hang up, follow-up SMS. Text: holding reply worded from policy, `handoff.requested` and a notice to the escalation contact. Triage: deterministic result stands | Safety handling unaffected |
| Duplicate reports for one unit | Advisory lock per unit + open-request check | One open request per unit and matching job, unless the new one is more severe |
| Operator command retried | Idempotency key, then Temporal Update id | Applied at most once; the original response is replayed |

The guarantees of a live call (heard text, interruption order, tool commits) are stated in
[voice-semantics.md](voice-semantics.md#guarantees).

## Limitations

- **Live providers.** Adapters follow the providers' published documentation and are
  exercised against local fake servers and fixtures built from documented payloads. None has
  been exercised against the live service. Details that could not be confirmed from the
  documentation are listed per provider in [integrations.md](integrations.md).
- **Not built or applied.** The Dockerfile and `docker-compose.yml` have not been built or
  run. The Terraform configuration passes `terraform validate` but has not been planned or
  applied.
- **SLA targets count elapsed time.** `acknowledge_within` and `schedule_within` run from
  the report in wall-clock time, not business hours; the policy has no business-hours flag
  for SLAs.
- **Command outcome of reschedule and assign-vendor.** These Updates return `accepted` once
  validated. If a later event supersedes the command before the workflow applies it (for
  example the request is cancelled first), the response does not say so; the timeline and
  decisions show what was applied. Cancel waits for the real outcome.
- **Per-replica state.** Live calls live in one API replica's memory. The voice concurrency
  limit is per replica, not global. Telnyx webhook event deduplication is in memory per
  replica; across replicas, idempotency rests on Telnyx de-duplicating the derived
  `command_id`.
- **Telnyx rejection.** A rejected call is answered, spoken to, and hung up on
  `call.speak.ended`. If that webhook never arrives, nothing hangs up until the caller does.
- **One PMS per deployment.** Buildium credentials are process-wide. `portfolios.pms_system`
  is recorded but does not select an adapter. Without a PMS, identity resolves only from the
  `parties` / `contact_points` / `occupancies` cache, and there is no CLI or API to maintain
  it.
- **Reasoning blocks** returned by the model are kept in process memory for the current tool
  loop only. A restart loses them, which costs only the reasoning context, not correctness.
- **Head-of-line blocking** per sender in the inbox is accepted in exchange for in-order
  replies. Messages that match a safety rule are exempt.
- **No rate limiting of outbound SMS per portfolio** (A2P throughput), no multi-region media,
  and no vendor availability model beyond proposed windows.
- **Voice tuning** (`VoiceSessionConfig`: endpointing, barge-in, pacing, marks, chunking,
  speculation, call limits) uses code defaults and is not exposed as configuration.
