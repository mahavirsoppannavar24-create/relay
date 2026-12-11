# Relay

Relay handles maintenance requests for property managers, rental operators and maintenance
providers. A tenant phones or texts about a problem. Relay holds the live conversation,
works out who the caller is and which unit they live in, and opens a durable request. It then
carries that request to a verified repair: triage, human approval, contractor sourcing,
scheduling with the tenant, reminders, completion check and close-out. All parties are kept
informed over voice, SMS and e-mail.

It is aimed at teams that run maintenance operations and want automation that keeps working
when one of its providers fails: a dropped call, a provider timeout or a restarted worker
must not cause a lost report, a duplicate text or an unapproved spend.

## The problem

The two parts of the problem run on very different time scales:

- **A live phone call** is a full-duplex audio stream with deadlines measured in
  milliseconds. The caller interrupts and talks over the agent. Echo and backchannels
  ("uh huh") must not count as interruptions. When the caller cuts in, generation must stop
  everywhere at once: the model stream, the synthesizer and the audio already buffered at the
  carrier. What the conversation records as said has to match what the caller actually heard.
- **A maintenance request** lives for hours or days. It waits on people (approvers, vendors,
  tenants), on timers (offer timeouts, reminders, escalations) and on external systems
  (property-management system, SMS and e-mail providers), and each of these fails
  independently. Every side effect must happen once, and some decisions must be made by an
  authorised human.

Relay implements its own voice engine on top of raw carrier media streams. No managed
voice-agent platform is involved. The durable lifecycle runs as a Temporal workflow, and
PostgreSQL is the system of record.

## Architecture at a glance

```mermaid
flowchart LR
    carriers["Carriers<br/>Twilio Media Streams, Telnyx Call Control"]
    msg["Messaging providers<br/>Twilio SMS, SendGrid"]
    ops["Operators<br/>OIDC bearer, console"]

    subgraph api["relay serve (API process)"]
        routes["Carrier routes<br/>signature checks, admission"]
        engine["Voice engine<br/>one session per call"]
        hooks["Messaging webhooks<br/>into transactional inbox"]
        opapi["Operator API /v1, SSE, console"]
    end

    subgraph worker["relay worker"]
        tw["Temporal worker<br/>maintenance workflow + activities"]
        inbox["Inbox router"]
        outbox["Outbox dispatcher"]
        reaper["Call reaper, summaries"]
    end

    pg[("PostgreSQL<br/>event log, inbox, outbox,<br/>projections, audit")]
    temporal[("Temporal")]
    speech["Deepgram / AssemblyAI<br/>ElevenLabs / Cartesia<br/>Anthropic"]
    pms["Buildium"]
    paging["PagerDuty / signed webhook"]

    carriers <--> routes --> engine
    engine <--> speech
    msg --> hooks --> pg
    ops --> opapi
    engine --> pg
    opapi --> pg
    opapi --> temporal
    engine -- "tools: report issue, signals" --> temporal
    temporal <--> tw
    tw --> pg
    tw --> pms
    inbox --> pg
    inbox --> temporal
    outbox --> pg
    outbox --> msg
    outbox --> paging
```

## What is technically interesting

- **Turn-taking as a single-owner state machine.** Each call runs as one task tree. Only the
  controller task changes turn state; every other task sends it messages. Endpointing,
  barge-in debounce, echo and backchannel filtering, speculation and timeouts are computed
  from deadlines rather than timer tasks. On a virtual-time event loop a call is therefore
  fully deterministic, so the tests can replay interruption races exactly.
- **Ordered interruption.** A confirmed barge-in gates the model stream, cancels synthesis,
  flushes the local pacer and sends the carrier `clear`, in that order, before the response
  scope unwinds. Side-effecting tool calls run in a separate session-scoped group, so an
  interruption never cancels them.
- **Spoken-truth reconciliation.** Playback marks are placed at word boundaries. Carriers
  echo a flushed mark exactly as they echo a played one, so a conservative rule is needed:
  only echoes that arrived before `clear` was sent count as heard. The heard text therefore
  never overstates what played. Conversation history keeps only what was heard; the event
  log records both the generated and the heard text.
- **Deterministic safety first.** Policy phrase rules run on every committed utterance and
  every inbound text, before any model call. Guidance for hazards (gas, fire, carbon
  monoxide, flooding and others) is spoken verbatim and cannot be interrupted. On-call
  paging never waits for the model. The model's classification can only raise severity.
- **Exactly-once effects across unreliable providers.** Idempotency keys are derived, never
  random. Inbound messages go through a transactional inbox and outbound messages through a
  transactional outbox. The outbox dispatcher uses leases and fencing tokens. When a send may
  or may not have reached the provider, the row goes to an explicit `unknown` state and is
  reconciled with the provider before any resend.
- **Human oversight in the workflow.** Approvals, emergency acknowledgements, cancellation,
  rescheduling and manual vendor assignment are Temporal Updates. Validators check role,
  approver limit and stage before anything changes. Every decision is recorded with the
  identity of the person who made it.

## Quick start (no provider credentials)

Requires Python 3.12 and [uv](https://docs.astral.sh/uv/). PostgreSQL is needed for the
integration tests and for running the processes.

```sh
uv sync --frozen

# Validate the example policy document
uv run relay policy validate examples/policy/portfolio.example.yaml

# See which capabilities the current environment enables, and what is missing
uv run relay capabilities

# Lint, type-check, unit tests (no external services)
make lint typecheck test-unit

# Integration tests: PostgreSQL (RELAY_TEST_DATABASE_URL, default local server) and
# Temporal's time-skipping test server
make test-integration

# Console helper tests (Node)
node --test tests/console/lib.test.cjs

# Voice pipeline benchmark against SIMULATED providers (orchestration overhead only)
uv run python -m bench.pipeline_bench --help
```

To run the processes against a local PostgreSQL, set environment variables. The processes
read only the environment, not `.env`; see [docs/configuration.md](docs/configuration.md).

```sh
export RELAY_DATABASE__URL=postgresql://postgres@127.0.0.1:5432/relay_dev
uv run relay migrate
uv run relay serve      # http://127.0.0.1:18100/healthz, /readyz, /console
uv run relay worker     # inbox router and call reaper; Temporal worker if configured
```

With only the database configured, every feature that needs a provider reports itself
unavailable and names the missing variables. The voice webhook answers with a spoken "line
unavailable" message, the operator API answers 503 `capability_unavailable`, and the
messaging webhooks answer 503. Nothing is simulated. `docker-compose.yml` defines a local
stack with PostgreSQL and a Temporal development server
(see [docs/deployment.md](docs/deployment.md)).

## Configuration overview

- **Process configuration** comes from `RELAY_*` environment variables, with `__` for
  nesting. It holds infrastructure addresses and provider credentials only. See
  `.env.example` and [docs/configuration.md](docs/configuration.md).
- **Operational policy** is a versioned, validated YAML document per portfolio
  (`relay.policy/v1`). It covers safety rules and guidance, on-call chains, triage
  categories, approval limits, vendor preferences, scheduling, verification and
  conversation wording. Policy documents are published and activated through
  `relay policy publish|activate` or the operator API. Workflows pin the version that was
  active when they started. Example: `examples/policy/portfolio.example.yaml`.
- **Routing data**: portfolios (`relay portfolio create`) and the numbers and addresses that
  route to them (`relay endpoint add`).

## External requirements

| Dependency | Needed for |
|---|---|
| PostgreSQL | Everything; the only hard requirement for both processes |
| Temporal | Maintenance workflows. Without it, emergencies are paged directly and the owed request is opened once Temporal is reachable again |
| Twilio and/or Telnyx | Voice. Twilio also provides SMS |
| Deepgram or AssemblyAI; ElevenLabs or Cartesia; Anthropic | Voice (all three), text replies and the classifier second opinion (Anthropic) |
| SendGrid | E-mail out (Mail Send) and in (Inbound Parse) |
| PagerDuty and/or an HTTPS endpoint | On-call paging |
| Buildium | Identity lookup and mirroring requests and work orders to the PMS |
| OIDC issuer | Operator API and console sign-in |

Credentials, scopes, webhooks and failure behaviour for each are described in
[docs/integrations.md](docs/integrations.md).

## Guarantees and limitations in brief

Guarantees, with their exact conditions, are stated in
[docs/voice-semantics.md](docs/voice-semantics.md) (calls) and
[docs/architecture.md](docs/architecture.md#failure-model-and-guarantees) (lifecycle and
messaging). In short:

- The recorded heard text of an assistant utterance never exceeds what was played to the
  caller. It may fall short by about one mark interval plus one round trip.
- A side-effecting tool call started during a call completes once, even if the caller
  interrupts, and its result stays in the history.
- Inbound messages are recorded before they are acknowledged and are routed at least once
  with idempotent steps. Outbound messages are never resent blindly after an ambiguous
  outcome. A message the provider cannot confirm is resent at most once, with the row
  marked `duplicate_risk`, or surfaced to operators, depending on configuration.
- Severity is never lowered by the model, and no spend is authorised without a recorded
  human decision or a policy limit.

Main limitations:

- Live provider paths have been exercised only against fixtures built from the providers'
  documentation, not against the live services.
- The container image, compose stack and Terraform have not been built, run or applied.
- SLA targets are measured in elapsed time from the report, not in business hours.
- Live calls are held in the memory of one API replica, and the voice concurrency limit
  applies per replica.
- One PMS credential serves the whole deployment.

The complete list is in [docs/architecture.md](docs/architecture.md#limitations), and what
has been verified, and how, is recorded in [docs/verification.md](docs/verification.md).

## Repository map

```
src/relay/
  realtime/       voice engine (session/), carrier transports, speech adapters, audio
  dialogue/       provider-neutral dialogue types; Anthropic streaming adapter
  agent/          text responder, tools, prompts, classifier, summarizer
  conversations/  identity, event store, context assembly, inbox router, voice call host,
                  prompt-reply grammar, safety escalation
  workflows/      maintenance-request Temporal workflow, activities, gateway
  integrations/   outbox dispatcher, Twilio SMS, SendGrid, paging, Buildium, signatures
  policy/         policy schema, loader, safety rules, business-hours calendar
  storage/        database pool, migrations, outbox/inbox/idempotency primitives
  app/            API and worker processes, operator API, OIDC, SSE, wiring, telemetry
  console/        operator console (static, vanilla JS)
  config/         settings and capability evaluation
  domain/         ids, errors, enums, clock
  cli.py          `relay` command
tests/            per-package suites; testkit/ holds the virtual-time loop and scripted doubles
bench/            voice pipeline benchmark (simulated providers)
deploy/terraform/ Azure Container Apps, PostgreSQL Flexible Server, Key Vault
examples/policy/  example portfolio policy
```

## Documentation

- [docs/architecture.md](docs/architecture.md): components, data flow, state machines,
  decisions, failure model, limitations
- [docs/voice-semantics.md](docs/voice-semantics.md): turn-taking, interruption,
  spoken-truth and tool-commit semantics of a call
- [docs/integrations.md](docs/integrations.md): each external provider
- [docs/configuration.md](docs/configuration.md): environment variables, policy documents,
  administration commands
- [docs/deployment.md](docs/deployment.md): running, migrations, containers, Azure,
  observability
- [docs/verification.md](docs/verification.md): what was verified and how

## License

Apache-2.0 (as declared in `pyproject.toml`).
