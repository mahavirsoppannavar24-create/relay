# Deployment and operations

How to run Relay, apply migrations, deploy it, and observe it.

**Status of the definitions in this repository.** The Dockerfile and `docker-compose.yml`
have not been built or run. The Terraform configuration in `deploy/terraform` passes
`terraform validate` but has never been planned or applied. Treat all three as reviewed
starting points, not proven deployments. What has been verified is recorded in
[verification.md](verification.md).

## Contents

- [Process roles](#process-roles)
- [Running from source](#running-from-source)
- [Migrations](#migrations)
- [Container image](#container-image)
- [Local stack (compose)](#local-stack-compose)
- [Azure (Terraform)](#azure-terraform)
- [Scaling and placement](#scaling-and-placement)
- [Shutdown and draining](#shutdown-and-draining)
- [Health and readiness](#health-and-readiness)
- [Observability](#observability)
- [Operational runbook notes](#operational-runbook-notes)

## Process roles

| Command | Role | Listens | Replicas |
|---|---|---|---|
| `relay serve` | API: carrier webhooks and media WebSockets, messaging webhooks, operator API, SSE, console | `RELAY_HTTP__HOST:RELAY_HTTP__PORT` (default `0.0.0.0:18100`) | Several; calls are held per replica |
| `relay worker` | Temporal worker, outbox dispatcher, inbox router, summaries, call reaper | nothing | Several; all loops are safe to run concurrently |
| `relay migrate` | Apply pending migrations and exit | nothing | Run once per release, before new processes start |

Both long-running roles need PostgreSQL. Temporal is required for maintenance workflows.
Without it the worker runs the database loops only, and the API reports workflows as
unavailable. Exit status: 2 for a configuration error, and 3 when `serve` fails to start.

## Running from source

```sh
uv sync --frozen
export RELAY_DATABASE__URL=postgresql://postgres@127.0.0.1:5432/relay_dev
uv run relay migrate          # or: make migrate
uv run relay serve
uv run relay worker
```

A Temporal development server (for example `temporal server start-dev`) can serve as
`RELAY_TEMPORAL__ADDRESS=127.0.0.1:7233`. Carriers and messaging providers must reach the API
over HTTPS at `RELAY_HTTP__PUBLIC_BASE_URL`. For a development machine this means a tunnel or
reverse proxy that terminates TLS and forwards WebSocket upgrades.

Makefile targets: `sync`, `lint`, `fmt`, `typecheck`, `test-unit`, `test-integration`, `test`,
`check` (lint, type check, tests), `migrate`, `clean`.

## Migrations

- Plain SQL files in `src/relay/storage/migrations`, applied in order:
  - `0001_initial`
  - `0002_outbox_reconciliation_columns`
  - `0003_pending_prompts_replay_index`
  - `0004_append_only_hardening_and_sender_auth`
- Forward-only. Each migration runs in its own transaction and is recorded with its
  checksum. An applied migration whose file has changed stops the run.
- Concurrent runners are serialised by a PostgreSQL advisory lock, so starting the migrate
  job twice is harmless.
- Run migrations before starting processes of a new release. Releases must keep the
  previous release's processes working against the migrated schema while they drain.
- `conversation_events`, `audit_log` and `decisions` are append-only, enforced by row
  triggers (UPDATE/DELETE) and statement triggers (TRUNCATE). Retention and deletion require
  a deliberate, privileged operation outside the application.
- **Runtime role.** `relay migrate --runtime-role <name>` applies the migrations and then
  creates (or updates) a login role for the API and worker: `NOSUPERUSER NOINHERIT`, owner of
  nothing, with only the DML the application needs, no UPDATE or DELETE on the append-only
  tables and read-only access to `schema_migrations`. Owning no table, it cannot disable
  the triggers. Its password is taken from `RELAY_RUNTIME_DB_PASSWORD` when set. Run
  migrations as the schema owner and the processes as the runtime role.

## Container image

`Dockerfile`, multi-stage:

- The build stage installs the locked dependencies with uv (`uv sync --frozen --no-dev`).
- The runtime stage is `python:3.12-slim` with the virtual environment only, running as an
  unprivileged user (uid 10001).
- `ENTRYPOINT ["relay"]`, default `CMD ["serve"]`. Run the other roles by overriding the
  command (`worker`, `migrate`).
- `EXPOSE 18100`, with a `HEALTHCHECK` against `/healthz` on `RELAY_HTTP__PORT`. Disable it
  for the worker role, which has no HTTP listener.
- `.dockerignore` keeps tests, documentation, local environment files and VCS data out of
  the build context.

## Local stack (compose)

`docker-compose.yml` defines:

| Service | Image / command | Host port |
|---|---|---|
| `postgres` | `postgres:17`, database `relay_dev` | `127.0.0.1:18132` |
| `temporal` | `temporalio/temporal` `server start-dev` (SQLite file in a volume) | `127.0.0.1:18133` (gRPC), `127.0.0.1:18134` (UI) |
| `relay-migrate` | `migrate`, runs after `postgres` is healthy | none |
| `relay-api` | `serve`, after migrate completed and Temporal is healthy | `127.0.0.1:18100` |
| `relay-worker` | `worker`, same dependencies | none |

The Relay services share `RELAY_DATABASE__URL` and `RELAY_TEMPORAL__ADDRESS` pointing at the
compose services. Compose also reads an optional `.env` file for provider credentials.
PostgreSQL trusts local connections, which is suitable only for local use.
`TEMPORAL_DEV_VERSION` pins the Temporal image tag (default `latest`).

## Azure (Terraform)

`deploy/terraform` (azurerm provider 5.16) provisions:

- a resource group and a Log Analytics workspace;
- a virtual network with a delegated subnet for Container Apps and one for PostgreSQL;
- a user-assigned managed identity;
- a Key Vault (RBAC authorization, purge protection on by default) holding every
  credential, plus the generated database secrets: `database-url` (the runtime role, used by
  the API and worker), `database-admin-url` (the server administrator, used only by the
  migrate job) and `database-runtime-password`. Every DSN uses
  `sslmode=verify-full` against the image's CA bundle;
- a PostgreSQL Flexible Server (version 17 by default) with private DNS, reachable only
  from the virtual network;
- a Container Apps environment with:
  - **API app**: external ingress, transport `auto` (HTTP and WebSocket), session affinity,
    single-revision mode. Startup and liveness probes use `/healthz`, readiness uses
    `/readyz`. Scale rules on CPU (primary) and concurrent HTTP requests. Defaults: 2-10
    replicas, 1 vCPU, 2 GiB.
  - **Worker app**: no ingress, CPU scale rule. Defaults: 1-3 replicas, 0.5 vCPU, 1 GiB.
  - **Migrate job**: manual trigger, runs `relay migrate --runtime-role <postgres_runtime_role>`
    (default `relay_app`) as the administrator.

Temporal is not provisioned. `temporal_address` and `temporal_namespace` point at a hosted
Temporal service, and TLS is enabled.

**Inputs.** Copy `terraform.tfvars.example`. Required variables include `subscription_id`,
`location`, `environment`, `container_image`, `temporal_address`, `temporal_namespace` and
the OIDC settings. Credentials go only through the sensitive `secrets` map, supplied as
`TF_VAR_secrets` or an untracked file. Keys are Key Vault secret names that map to
environment variables:

| Secret name | Variable |
|---|---|
| `anthropic-api-key` (required) | `RELAY_ANTHROPIC__API_KEY` |
| `temporal-api-key` (required) | `RELAY_TEMPORAL__API_KEY` |
| `twilio-auth-token`, `twilio-shared-signing-keys` | `RELAY_TWILIO__AUTH_TOKEN`, `RELAY_TWILIO__SHARED_SIGNING_KEYS` |
| `telnyx-api-key` | `RELAY_TELNYX__API_KEY` |
| `deepgram-api-key`, `assemblyai-api-key` | `RELAY_DEEPGRAM__API_KEY`, `RELAY_ASSEMBLYAI__API_KEY` |
| `elevenlabs-api-key`, `cartesia-api-key` | `RELAY_ELEVENLABS__API_KEY`, `RELAY_CARTESIA__API_KEY` |
| `buildium-client-secret` | `RELAY_BUILDIUM__CLIENT_SECRET` |
| `sendgrid-api-key`, `sendgrid-inbound-token` | `RELAY_SENDGRID__API_KEY`, `RELAY_SENDGRID__INBOUND_TOKEN` |
| `paging-webhook-secret`, `pagerduty-routing-key` | `RELAY_PAGING__WEBHOOK_SECRET`, `RELAY_PAGING__PAGERDUTY_ROUTING_KEY` |

- The apps receive secrets as Key Vault references resolved with the managed identity.
  Secret values are written with write-only attributes, so they do not enter Terraform
  state; increase `secrets_version` to push changed values.
- Non-secret settings (account SIDs, voice ids, sender addresses, provider selection) go in
  `extra_env`. Validation rejects names that look like credentials.
- `RELAY_HTTP__DRAIN_TIMEOUT_S` is set to `termination_grace_period_seconds - 60` (default
  grace 600 s).
- `RELAY_HTTP__PUBLIC_BASE_URL` defaults to the API app's generated hostname, or to
  `public_base_url` when a custom domain is used.

**Outputs:** `public_fqdn`, `public_base_url`, `key_vault_uri`, `postgres_fqdn`,
`resource_group_name`, `migrate_job_name`, `managed_identity_client_id`.

**Release sequence:**

1. Push the image.
2. `terraform apply` with the new `container_image`.
3. Start the migrate job: `az containerapp job start --name <migrate_job_name> --resource-group <resource_group_name>`.
4. Wait for it to complete before the new revision takes traffic.

**Unconfirmed against Azure:**

- Whether session affinity matters for carrier WebSockets. Carriers do not return the
  affinity cookie, and an open WebSocket stays on its replica regardless.
- Whether the HTTP scale rule counts open WebSockets. CPU is the primary signal for that
  reason.
- Whether asyncpg accepts the generated `sslmode=verify-full` DSN with `sslrootcert` pointing
  at the image's CA bundle, and whether that bundle carries the root the server chains to.
- The runtime role's grants against Azure Database for PostgreSQL (the administrator there
  is not a superuser).
- Whether Key Vault references resolve before role assignments propagate on a first apply,
  which may need a second apply.

## Scaling and placement

- **API replicas** hold live calls in memory. Each enforces
  `RELAY_VOICE__MAX_CONCURRENT_CALLS` independently. Plan capacity as replicas times limit,
  and scale on CPU. A replica's calls end when the replica ends; see
  [Shutdown and draining](#shutdown-and-draining).
- **Worker replicas** scale freely. Temporal distributes workflow and activity tasks, and the
  database loops claim with `FOR UPDATE SKIP LOCKED` and leases.
- **Buildium** allows 10 requests per second per API key. The client enforces that budget
  per process, so several processes sharing one key can exceed it together; reduce the
  worker count or accept 429 retries.
- **PostgreSQL connections:** each process opens up to `RELAY_DATABASE__MAX_POOL` pooled
  connections. The API process also holds one dedicated LISTEN connection.

## Shutdown and draining

On SIGTERM, the API:

1. marks itself draining. `/readyz` returns 503, and new calls are rejected with a spoken
   message;
2. waits up to `RELAY_HTTP__DRAIN_TIMEOUT_S` for active calls to finish;
3. lets uvicorn close the remaining connections. SSE streams end with a `shutdown` event.

Set the platform's termination grace period longer than the drain timeout; the Terraform
configuration leaves 60 s. Calls still active at the deadline are ended, and the dropped-call
follow-up applies.

The worker stops its loops. Temporal reassigns in-flight activities after their timeouts,
and leased inbox and outbox rows become claimable when their leases expire.

## Health and readiness

| Endpoint | Meaning |
|---|---|
| `GET /healthz` | Process is up. No dependency checks |
| `GET /readyz` | 200 when the database answers, Temporal is reachable or not configured, and the replica is not draining. Otherwise 503. The body lists each check. `delivery` reports `degraded: ...` (still 200) when an active policy routes an on-call contact to a channel with no configured deliverer |

An unconfigured provider does not make a replica unready. `relay capabilities` and
`GET /v1/capabilities` report what is available. The worker also checks every active
policy: an on-call contact routed to a channel without a deliverer is logged at error level,
waiting rows are counted in the `relay.outbox.undeliverable{channel}` gauge, and
`GET /v1/delivery/undeliverable` lists them.

**Request size.** Bodies are bounded before authentication: 64 KiB by default (carrier and
messaging webhooks, `/v1` commands), 256 KiB for publishing a policy, 32 MiB for SendGrid
Inbound Parse (checked after its path token). Larger bodies get 413 `payload_too_large`;
a declared `Content-Length` over the limit is refused without reading. Request headers are
bounded at 16 KiB. Connection-count limits belong at the ingress.

## Observability

**Logs.** JSON lines on stderr (`RELAY_OBSERVABILITY__LOG_JSON=true`), at
`RELAY_OBSERVABILITY__LOG_LEVEL`.

- Extra fields pass an allowlist (identifiers ending in `_id` or `_sid`, plus a fixed set of
  operational keys). Exception messages are omitted, because provider errors can echo
  request content. Exception types are kept.
- Fields outside the allowlist are dropped, which keeps free-form personal data out of logs.

**Traces and metrics** are exported over OTLP/HTTP to
`RELAY_OBSERVABILITY__OTLP_ENDPOINT`, with the service name from
`RELAY_OBSERVABILITY__SERVICE_NAME` and the process role as resource attribute
`relay.role`. Without an
endpoint, instruments are no-ops.

Spans: `voice.session`, `voice.turn`, `voice.llm`, `voice.tts`, `voice.tool`,
`voice.interrupt`, `text.turn`, `inbox.route`, `outbox.deliver`, `pms.call`.

| Metric | Type | Meaning |
|---|---|---|
| `relay.voice.endpoint_to_first_token` | histogram (ms) | Turn committed to first model token |
| `relay.voice.endpoint_to_first_audio` | histogram (ms) | Turn committed to first audio frame sent |
| `relay.voice.first_token_to_first_audio` | histogram (ms) | Synthesis latency as seen by the caller |
| `relay.voice.barge_in_to_clear` | histogram (ms) | Interruption confirmed to carrier `clear` |
| `relay.voice.reconcile_wait` | histogram (ms) | Wait for mark echoes after `clear` |
| `relay.voice.active_sessions` | up-down counter | Live calls on the replica |
| `relay.voice.turns` | counter | Committed user turns, by endpoint reason |
| `relay.voice.barge_ins` | counter | Confirmed interruptions |
| `relay.voice.backchannels_ignored` | counter | Backchannel speech discarded during agent speech |
| `relay.voice.inbound_frames_dropped` | counter | Inbound audio frames dropped because a bounded buffer was full (transport or recognizer side) |
| `relay.provider.errors` | counter | Provider errors, by provider |
| `relay.outbox.delivered` / `failed` / `ambiguous` | counter | Outbound delivery outcomes |
| `relay.outbox.lag` | histogram (ms) | Enqueue to provider acceptance |
| `relay.inbox.routed` / `relay.inbox.lag` | counter / histogram | Inbound routing |
| `relay.webhook.rejected` | counter | Webhooks failing authentication, by provider |

Common attributes include `relay.conversation_id`, `relay.call_session_id`, `relay.carrier`,
`relay.provider`, `relay.channel`, `relay.interrupted`, `relay.endpoint_reason`,
`relay.speculative_hit`, `relay.tool`, `relay.outcome` and `relay.reason`.

**Suggested alerts.**

- `relay.webhook.rejected` above zero: a misconfigured public URL, rotated credentials, or
  probing.
- Outbox rows in `unknown` or `dead`, or any `duplicate_risk`.
- Inbox rows in `dead`.
- Growth in `relay.outbox.lag` or `relay.inbox.lag`.
- `relay.provider.errors` by provider.
- `/readyz` failures.
- Requests flagged `pms_sync_failed`, `classifier_unavailable` or
  `emergency_chain_exhausted`.

## Operational runbook notes

- **Outbox rows in `unknown`** resolve on their own through status callbacks or
  reconciliation within the reconcile window. Rows in `dead` need a person to check the
  provider's console and contact the recipient if needed. `duplicate_risk` marks a message
  that may have been delivered twice.
- **Inbox rows in `dead`** have exhausted their attempts. Until they are resolved, later
  messages from the same sender stay blocked behind them.
- **An emergency with no acknowledgement** pages each contact of the on-call chain in turn.
  When the chain is exhausted, the request is flagged and stays in the emergency phase until
  someone acknowledges it through the API or console.
- **Policy changes** apply to new requests immediately and to conversations within 30 s.
  Running requests keep their pinned version.
- **Rotating the Twilio auth token:** webhook signatures are verified against the single
  configured auth token, so update `RELAY_TWILIO__AUTH_TOKEN` together with the rotation at
  Twilio. Calls being admitted at that moment are refused, because their per-call stream
  URLs were derived from the old token.
