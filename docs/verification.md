# Verification

What has been verified, how, and what has not. Every number below comes from a command that
was run against this revision of the repository on 2026-12-10 (UTC 2026-12-11), with Python
3.12.16, uv 0.13.14, PostgreSQL 19 and the Temporal Python SDK 1.38.0 (its time-skipping
test server). Nothing here was measured against a live provider or a deployed environment.

The document has three parts, in decreasing order of confidence:

1. [Verified by automated tests in a local environment](#1-verified-by-automated-tests-in-a-local-environment)
2. [Implemented against provider documentation, not exercised live](#2-implemented-against-provider-documentation-not-exercised-live)
3. [Not executed](#3-not-executed)

## 1. Verified by automated tests in a local environment

### Static checks and build

| Command | Result |
|---|---|
| `uv lock --check` | 68 packages resolved, lock file consistent |
| `uv sync --frozen` | installs from the lock file |
| `uv run ruff check src tests bench` | all checks passed |
| `uv run ruff format --check src tests bench` | 232 files already formatted |
| `uv run mypy` (strict; `src/relay`, `tests`, `bench`) | no issues in 232 source files |
| `node --test tests/console/lib.test.cjs` (Node 26) | 26 tests, 26 passed |
| `terraform fmt -check -recursive` in `deploy/terraform` | no changes |
| `terraform init -backend=false && terraform validate` | configuration valid |

### Test suite

`uv run pytest` runs every Python test: unit tests, PostgreSQL integration tests (each test
gets its own database cloned from a migrated template) and Temporal workflow tests on the
time-skipping test server. No test is skipped when PostgreSQL is reachable.

| Run | Result |
|---|---|
| Full suite, final run | 876 passed, 0 failed, 0 skipped (114 s) |
| Full suite, three consecutive runs of the preceding revision (the final revision adds one benchmark test) | 875 passed each time, 0 failed, 0 skipped (64 s, 68 s, 68 s) |
| `make test-unit` (`-m "not postgres and not temporal"`), final revision | 601 passed |
| `make test-integration` (`-m "postgres or temporal"`) | 275 passed |

Tests per package (collected by the final run):

| Package | Tests | What they establish |
|---|---:|---|
| `tests/realtime_session` | 72 | Voice engine on a virtual-time event loop: endpointing modes, barge-in versus backchannel and echo, interruption order (no audio after `clear`, model stream closed, synthesis cancelled, no leaked tasks), heard-text reconciliation never over-reporting (property-based over latencies, interrupt times and mark intervals), side-effecting tools surviving barge-in exactly once, speculation adopt and abort, backpressure, provider failures, hangup in every state |
| `tests/transports` | 123 | Twilio Media Streams and Telnyx media transports and carrier routes against fixtures built from the documented message formats: handshake signatures, per-call Twilio stream URLs (replay, forged `start` frames, expiry, single use), Telnyx re-sequencing (virtual time), marks, `clear`, hangup |
| `tests/speech` | 59 | Deepgram, AssemblyAI, ElevenLabs and Cartesia adapters against local WebSocket servers replaying documented message shapes |
| `tests/agent` | 112 | Dialogue tools and text responder: idempotency bound to the target (slot selections, details, reports, successor requests after closure), callback limits and sanitising, emergency reports sharing the escalator's incident ids, unverified e-mail senders |
| `tests/conversations` | 97 | Event store, identity, context assembly, prompt-reply grammar, inbox router (emergency pre-screen, per-sender order, fencing), voice call host (stream claim, follow-ups, time limit), safety escalation (incident scoping, direct pages, owed-report retries) |
| `tests/workflows` | 55 | Maintenance workflow on the time-skipping server: lifecycle, approvals, sourcing, scheduling, verification, cancellation and compensation, emergency raise and escalation, SLA breaches and escalation chain, continue-as-new with pending commands, replay of recorded histories; activities against PostgreSQL |
| `tests/integrations` | 124 | Outbox dispatcher (leases, fencing, `unknown` and reconciliation, urgent slots), Twilio SMS, SendGrid (Mail Send, Inbound Parse signing, sender alignment, declared charsets), paging (PagerDuty incidents, acknowledge and resolve, signed webhook), Buildium |
| `tests/app` | 107 | API and worker composition, OIDC verification (key rotation, portfolio scope fail-closed, loopback-only plain http), request body limits, error logging without secrets, operator API, SSE, delivery coverage |
| `tests/integration` | 13 | Migrations, append-only triggers (including TRUNCATE), runtime role privileges, outbox and inbox uniqueness, change notifications, Temporal environment |
| `tests/e2e` | 5 | API and worker in one process with Temporal's time-skipping server and scripted providers: a voice report through vendor acceptance and tenant SMS to a closed request; a gas report by SMS that pages the first on-call contact and sends guidance without the dialogue model; an approval-gated category; a dropped call with one follow-up SMS; a call rejected when voice is unavailable |
| `tests/unit` | 82 | Domain types, settings (including empty variables and token strength), policy model and safety rules, signatures, audio codec, virtual-time loop |
| `tests/console` | 21 | Console assets served by the API, CSP, no external URLs or inline code, tokens never persisted, commands send idempotency keys, console calls only documented endpoints; also runs the Node tests |
| `tests/bench` | 6 | Benchmark harness smoke runs, including a run with speculation enabled |

Provider contract tests use fixtures built from the providers' published payload formats and
are labelled as such in the test modules.

### Process entry points

These checks ran against a scratch PostgreSQL database with only the database configured. The
processes connected as the runtime role created by `relay migrate --runtime-role`.

| Check | Observed |
|---|---|
| `relay migrate` on an empty database | applied 0001 to 0004; a second run reports the schema up to date |
| `relay migrate --runtime-role <role>` | role created and grants applied |
| `relay policy validate examples/policy/portfolio.example.yaml` | valid, exit 0 |
| `relay portfolio create`, `relay policy publish --activate`, `relay endpoint add`, `relay endpoint list` | each succeeded |
| `relay openapi` | OpenAPI 3.1 document with 20 paths |
| `relay capabilities` with `.env.example` exported unchanged | database available; every provider capability unavailable with its missing variables named |
| `relay serve` / `relay worker` without `RELAY_DATABASE__URL` | exit 2, "database is not configured" |
| `relay serve` with an unreachable database | startup fails, exit 3 |
| `relay serve` with a weak `RELAY_SENDGRID__INBOUND_TOKEN` | refused at start-up; the error does not echo the value |
| `GET /healthz` | 200 |
| `GET /readyz` | 200: database `ok`, temporal `not configured`, delivery `degraded: on-call routes without a deliverer (page, sms)` |
| `GET /v1/requests`, `GET /v1/capabilities` without OIDC configuration | 503 `capability_unavailable` naming `RELAY_OIDC__ISSUER, RELAY_OIDC__AUDIENCE` |
| `POST /voice/twilio/inbound` without Twilio configuration | TwiML `<Say>` and `<Hangup/>` |
| `POST /voice/twilio/status`, `/voice/telnyx/webhook`, `/webhooks/twilio/sms`, `/webhooks/sendgrid/inbound/{token}` without configuration | 503 naming the missing variables |
| `POST /webhooks/twilio/sms` and `/voice/twilio/inbound` unsigned, and `/webhooks/sendgrid/inbound/{token}` with a wrong token, with test credentials configured | 403 |
| `POST /v1/requests/{id}/cancel` declaring a 95 MB body | 413 `payload_too_large` before the body is read |
| `GET /console/`, `GET /console/config.json` | 200 |
| `relay worker` with only the database | inbox, reaper and delivery-coverage loops started; each unavailable channel logged with its missing variables; every on-call route without a deliverer logged at error level; exit 0 on SIGTERM |
| `relay serve` on SIGTERM | "Application shutdown complete" |

### Voice pipeline benchmark (simulation)

`bench/pipeline_bench.py` runs the real voice engine on the real event loop against
simulated providers whose delays are drawn from lognormal distributions. The provider delays
are inputs and were not measured from any provider. The results are simulation output and are
not production latency. Engine overhead is the engine-measured endpoint-to-first-audio time
minus the simulated provider delay on that path, so it also contains the timer lateness of the
simulated sleeps. Unrelated workloads were using most of the host's CPUs during the runs below,
so the figures show overhead under contention and are not a best case.

Inputs for all runs (median:sigma): STT end-of-turn 280:0.35 ms; LLM first token 450:0.4 ms,
inter-token 25:0.3 ms; TTS first audio 220:0.35 ms, rate 4:0.25x real time; carrier one-way
35:0.3 ms; provider endpointing.

| Command | Turns | Engine overhead p50 / p95 / p99 / max (ms) | Endpoint to first audio p50 / p95 (ms) | Event-loop lag p99 (ms) | Mid-utterance stalls | CPU per turn |
|---|---:|---|---|---:|---:|---:|
| `--sessions 20 --turns 3 --seed 1` | 60 of 60 | 7.5 / 21.6 / 23.2 / 23.4 | 904.5 / 1273.6 | 4.0 | 0 | 32.9 ms |
| `--sessions 50 --turns 3 --seed 2` | 150 of 150 | 7.1 / 22.3 / 31.8 / 34.9 | 893.9 / 1275.0 | 7.4 | 0 | 31.9 ms |
| `--sessions 10 --turns 3 --seed 1 --speculation` | 30 of 30 (29 adopted speculatively) | single non-speculative turn: 4.3 | single turn: 915.3 | 3.9 | 0 | 49.1 ms |

No session failed in any of these runs. CPU per turn includes the simulation doubles.

## 2. Implemented against provider documentation, not exercised live

These paths are implemented from the providers' published documentation and tested against
local fake servers and documented payload fixtures. They need credentials or infrastructure
to exercise for real, and none has been run against the live service. Points the
documentation left open are listed under "Unconfirmed" for each provider in
[integrations.md](integrations.md).

| Integration | Not yet exercised live |
|---|---|
| Twilio Voice (Media Streams) | Signed voice webhook; signed WebSocket handshake over the per-call stream URL path; `start.customParameters` returned verbatim; REST hangup |
| Telnyx Call Control | Ed25519 webhook and stream signatures; answer with bidirectional RTP streaming; `call.hangup` |
| Deepgram, AssemblyAI | Live streaming recognition, endpointing and finalisation |
| ElevenLabs, Cartesia | Live streaming synthesis in 8 kHz mu-law with word alignment |
| Anthropic | Messages streaming with tool use, timeouts and retry before first token |
| Twilio Programmable Messaging | Sending, status callbacks, inbound webhook, reconciliation lookups with Smart Encoding disabled |
| SendGrid | Mail Send; Inbound Parse with path token, signed webhook verification, SPF/DKIM fields and declared charsets |
| PagerDuty Events v2 and the signed webhook | Trigger, acknowledge and resolve under one incident key |
| Buildium Open API | Tenant, lease, unit and property lookup; service requests, work orders, vendors |
| OIDC identity provider | Discovery, JWKS rotation, role and portfolio claims from a real issuer; console sign-in with PKCE |
| Temporal service | The workflow has run only on the time-skipping test server, not on a Temporal server or Temporal Cloud |
| OpenTelemetry | Spans and metrics are asserted with the in-memory SDK; export to an OTLP collector has not been run |
| PostgreSQL in Azure | The runtime role's grants on Azure Database for PostgreSQL (where the administrator is not a superuser); `sslmode=verify-full` with the image's CA bundle |

## 3. Not executed

- The container image has not been built from the `Dockerfile`, and it has not been run.
- The local compose stack in `docker-compose.yml` has not been started.
- The Azure deployment's Terraform configuration passes `terraform validate` but has never
  been planned or applied, and no Azure resources have been created.
- For production-scale load, the only figures are the simulation above. Throughput of the
  inbox and outbox against a production database, and voice concurrency with real providers,
  have not been measured.
