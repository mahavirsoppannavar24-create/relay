"""Command-line entry point (``relay``).

Process roles:      ``serve`` (API), ``worker`` (Temporal worker and background loops).
Administration:     ``migrate``; ``portfolio create``; ``endpoint add|list``;
                    ``policy validate|publish|activate|list``; ``capabilities``; ``openapi``.

Administrative commands act directly on the database configured by ``RELAY_DATABASE__URL``
and write ``audit_log`` rows attributed to ``cli:<os user>`` (or ``--by``). Exit codes: 0
success, 1 the input was rejected (invalid policy, unknown portfolio, conflicting endpoint),
2 configuration error.
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import json
import signal
import sys
import uuid
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import Any

from relay.config.capabilities import evaluate_capabilities
from relay.config.settings import Settings, load_settings
from relay.domain.errors import ConfigurationError, NotFound, PolicyInvalid, RelayError


def _dsn(settings: Settings) -> str:
    if settings.database.url is None:
        raise ConfigurationError("database", ["RELAY_DATABASE__URL is not set"])
    return settings.database.url.get_secret_value()


async def _with_connection[T](fn: Callable[[Any], Awaitable[T]]) -> T:
    from relay.storage.db import connect_single

    conn = await connect_single(_dsn(load_settings()))
    try:
        return await fn(conn)
    finally:
        await conn.close()


RUNTIME_PASSWORD_ENV = "RELAY_RUNTIME_DB_PASSWORD"  # noqa: S105 - a variable name


async def _migrate(runtime_role: str | None) -> int:
    import os

    from relay.storage.migrate import MigrationError, apply_migrations, grant_runtime_role

    password = os.environ.get(RUNTIME_PASSWORD_ENV) or None

    async def run(conn: Any) -> tuple[list[Any], bool | None]:
        applied = await apply_migrations(conn)
        if runtime_role is None:
            return applied, None
        return applied, await grant_runtime_role(conn, runtime_role, password=password)

    try:
        applied, created = await _with_connection(run)
    except MigrationError as exc:
        print(f"migrate: {exc.message}", file=sys.stderr)
        return 1
    for mig in applied:
        print(f"applied {mig.version:04d}_{mig.name}")
    if not applied:
        print("database schema is up to date")
    if runtime_role is not None:
        print(f"runtime role {runtime_role} {'created' if created else 'updated'}; grants applied")
    return 0


def _policy_validate(path: Path) -> int:
    from relay.policy.loader import load_policy_file, policy_sha256

    try:
        policy = load_policy_file(path)
    except PolicyInvalid as exc:
        for v in exc.violations:
            print(f"{path}: {v.path}: {v.message}", file=sys.stderr)
        return 1
    print(f"{path}: valid (portfolio={policy.metadata.portfolio}, sha256={policy_sha256(policy)})")
    return 0


def _capabilities() -> int:
    statuses = evaluate_capabilities(load_settings())
    out = {
        name: {"available": st.available, "missing": list(st.missing)}
        for name, st in sorted(statuses.items())
    }
    print(json.dumps(out, indent=2))
    return 0


# --- administration ----------------------------------------------------------------------------


async def _portfolio_id(conn: Any, slug: str) -> uuid.UUID:
    pid: uuid.UUID | None = await conn.fetchval("SELECT id FROM portfolios WHERE slug = $1", slug)
    if pid is None:
        raise NotFound(f"portfolio {slug!r} does not exist")
    return pid


async def _audit(
    conn: Any, by: str, portfolio_id: uuid.UUID | None, action: str, target: str, details: Any
) -> None:
    await conn.execute(
        """
        INSERT INTO audit_log (portfolio_id, actor_kind, actor_id, action, target_kind,
                               target_id, details)
        VALUES ($1, 'system', $2, $3, $4, $5, $6)
        """,
        portfolio_id,
        by,
        action,
        "portfolio" if action.startswith(("policy", "portfolio")) else "channel_endpoint",
        target,
        details,
    )


async def _policy_publish(slug: str, text: str, activate: bool, by: str) -> int:
    from relay.policy import store as policy_store
    from relay.storage.notify import Change, ChangeKind, notify_change

    async def run(conn: Any) -> int:
        async with conn.transaction():
            pid = await _portfolio_id(conn, slug)
            version, created = await policy_store.publish(
                conn, pid, text, published_by=by, activate=activate
            )
            await _audit(
                conn, by, pid, "policy_publish", slug,
                {"version": version.version, "sha256": version.sha256, "created": created,
                 "activate": activate},
            )  # fmt: skip
            await notify_change(conn, Change(ChangeKind.POLICY, pid, slug, {"action": "publish"}))
        state = "published" if created else "already published"
        active = " (active)" if version.is_active else ""
        print(f"{slug}: version {version.version} {state}{active}, sha256={version.sha256}")
        return 0

    return await _with_connection(run)


async def _policy_activate(slug: str, version: int, by: str) -> int:
    from relay.policy import store as policy_store
    from relay.storage.notify import Change, ChangeKind, notify_change

    async def run(conn: Any) -> int:
        async with conn.transaction():
            pid = await _portfolio_id(conn, slug)
            await conn.execute("SELECT 1 FROM portfolios WHERE id = $1 FOR UPDATE", pid)
            await policy_store.activate_version(conn, pid, version, activated_by=by)
            await _audit(conn, by, pid, "policy_activate", f"{slug}/v{version}", {})
            await notify_change(conn, Change(ChangeKind.POLICY, pid, slug, {"action": "activate"}))
        print(f"{slug}: version {version} is active")
        return 0

    return await _with_connection(run)


async def _policy_list(slug: str) -> int:
    async def run(conn: Any) -> int:
        pid = await _portfolio_id(conn, slug)
        rows = await conn.fetch(
            "SELECT version, sha256, published_by, published_at, is_active FROM policy_versions "
            "WHERE portfolio_id = $1 ORDER BY version",
            pid,
        )
        for r in rows:
            mark = "*" if r["is_active"] else " "
            print(
                f"{mark} v{r['version']}  {r['published_at'].isoformat(timespec='seconds')}  "
                f"{r['published_by']}  {r['sha256'][:16]}"
            )
        if not rows:
            print(f"{slug}: no policy versions")
        return 0

    return await _with_connection(run)


async def _portfolio_create(slug: str, name: str, pms: str | None, by: str) -> int:
    from relay.domain.ids import new_uuid7

    async def run(conn: Any) -> int:
        async with conn.transaction():
            existing = await conn.fetchrow(
                "SELECT id, display_name FROM portfolios WHERE slug = $1", slug
            )
            if existing is not None:
                print(f"{slug}: already exists ({existing['id']})")
                return 0
            pid = new_uuid7()
            await conn.execute(
                "INSERT INTO portfolios (id, slug, display_name, pms_system) "
                "VALUES ($1, $2, $3, $4)",
                pid,
                slug,
                name,
                pms,
            )
            await _audit(conn, by, pid, "portfolio_create", slug, {"display_name": name})
        print(f"{slug}: created ({pid})")
        return 0

    return await _with_connection(run)


def _endpoint_address(channel: str, address: str) -> str:
    from relay.conversations.identity import normalize_email, normalize_phone

    normalized = normalize_email(address) if channel == "email" else normalize_phone(address)
    if normalized is None:
        expected = "an e-mail address" if channel == "email" else "an E.164 phone number"
        raise ValueError(f"{address!r} is not {expected}")
    return normalized


async def _endpoint_add(slug: str, channel: str, address: str, provider: str, by: str) -> int:
    normalized = _endpoint_address(channel, address)

    async def run(conn: Any) -> int:
        async with conn.transaction():
            pid = await _portfolio_id(conn, slug)
            row = await conn.fetchrow(
                """
                INSERT INTO channel_endpoints (channel, address, portfolio_id, provider)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (channel, address) DO NOTHING
                RETURNING portfolio_id
                """,
                channel,
                normalized,
                pid,
                provider,
            )
            if row is None:
                owner = await conn.fetchrow(
                    "SELECT e.portfolio_id, e.provider, p.slug FROM channel_endpoints e "
                    "JOIN portfolios p ON p.id = e.portfolio_id "
                    "WHERE e.channel = $1 AND e.address = $2",
                    channel,
                    normalized,
                )
                if owner["portfolio_id"] != pid or owner["provider"] != provider:
                    print(
                        f"error: {channel} {normalized} already routes to {owner['slug']} "
                        f"via {owner['provider']}",
                        file=sys.stderr,
                    )
                    return 1
                print(f"{channel} {normalized} -> {slug} ({provider}) already present")
                return 0
            await _audit(
                conn, by, pid, "endpoint_add", f"{channel}:{normalized}", {"provider": provider}
            )
        print(f"{channel} {normalized} -> {slug} ({provider})")
        return 0

    return await _with_connection(run)


async def _endpoint_list(slug: str | None) -> int:
    async def run(conn: Any) -> int:
        rows = await conn.fetch(
            """
            SELECT e.channel, e.address, e.provider, p.slug FROM channel_endpoints e
            JOIN portfolios p ON p.id = e.portfolio_id
            WHERE $1::text IS NULL OR p.slug = $1
            ORDER BY p.slug, e.channel, e.address
            """,
            slug,
        )
        for r in rows:
            print(f"{r['slug']}\t{r['channel']}\t{r['address']}\t{r['provider']}")
        return 0

    return await _with_connection(run)


def _openapi(output: Path | None) -> int:
    from relay.app.api import create_app

    document = create_app(load_settings()).openapi()
    text = json.dumps(document, indent=2, sort_keys=False) + "\n"
    if output is None:
        sys.stdout.write(text)
    else:
        output.write_text(text, encoding="utf-8")
        print(f"wrote {output}", file=sys.stderr)
    return 0


# --- process roles -----------------------------------------------------------------------------


def _configure(role: str) -> Callable[[], None]:
    from relay.app.telemetry import configure_logging, configure_telemetry

    settings = load_settings()
    configure_logging(settings.observability)
    return configure_telemetry(settings.observability, role=role)


def _serve() -> int:
    from relay.app.api import serve

    settings = load_settings()
    _dsn(settings)  # the one hard requirement: fail before binding a port
    shutdown = _configure("api")
    try:
        return serve(settings)
    finally:
        shutdown()


async def _worker() -> int:
    from relay.app.worker import run_worker

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await run_worker(load_settings(), stop)
    return 0


def _default_actor() -> str:
    try:
        return f"cli:{getpass.getuser()}"
    except (KeyError, OSError):
        return "cli:unknown"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="relay")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("serve", help="run the API process (HTTP, WebSockets, operator API)")
    sub.add_parser("worker", help="run the worker process (Temporal worker, background loops)")
    migrate = sub.add_parser("migrate", help="apply database migrations")
    migrate.add_argument(
        "--runtime-role",
        default=None,
        help=(
            "after migrating, create or update this login role for the API and worker and "
            "grant it only what they need (no ownership, no TRUNCATE, no UPDATE/DELETE on the "
            f"append-only tables); its password is read from {RUNTIME_PASSWORD_ENV}"
        ),
    )

    policy = sub.add_parser("policy", help="policy documents")
    policy_sub = policy.add_subparsers(dest="policy_command", required=True)
    validate = policy_sub.add_parser("validate", help="validate a policy YAML file")
    validate.add_argument("path", type=Path)
    publish = policy_sub.add_parser("publish", help="publish a policy version")
    publish.add_argument("--portfolio", required=True)
    publish.add_argument("path", type=Path)
    publish.add_argument("--activate", action="store_true", help="make it the active version")
    publish.add_argument("--by", default=None, help="recorded publisher (default cli:<user>)")
    activate = policy_sub.add_parser("activate", help="activate a published version")
    activate.add_argument("--portfolio", required=True)
    activate.add_argument("version", type=int)
    activate.add_argument("--by", default=None)
    listing = policy_sub.add_parser("list", help="list policy versions")
    listing.add_argument("--portfolio", required=True)

    portfolio = sub.add_parser("portfolio", help="portfolios")
    portfolio_sub = portfolio.add_subparsers(dest="portfolio_command", required=True)
    create = portfolio_sub.add_parser("create", help="create a portfolio")
    create.add_argument("slug")
    create.add_argument("--name", required=True, help="display name")
    create.add_argument("--pms", default=None, help="property-management system, e.g. buildium")
    create.add_argument("--by", default=None)

    endpoint = sub.add_parser("endpoint", help="inbound numbers and addresses")
    endpoint_sub = endpoint.add_subparsers(dest="endpoint_command", required=True)
    add = endpoint_sub.add_parser("add", help="route an inbound number/address to a portfolio")
    add.add_argument("--portfolio", required=True)
    add.add_argument("--channel", required=True, choices=["voice", "sms", "email"])
    add.add_argument("--address", required=True, help="E.164 number or e-mail address")
    add.add_argument("--provider", required=True, choices=["twilio", "telnyx", "sendgrid"])
    add.add_argument("--by", default=None)
    elist = endpoint_sub.add_parser("list", help="list inbound endpoints")
    elist.add_argument("--portfolio", default=None)

    sub.add_parser("capabilities", help="print capability availability from configuration")
    openapi = sub.add_parser("openapi", help="write the OpenAPI document")
    openapi.add_argument("--output", "-o", type=Path, default=None, help="file (default stdout)")
    return parser


def _dispatch(args: argparse.Namespace) -> int:
    by = getattr(args, "by", None) or _default_actor()
    match args.command:
        case "serve":
            return _serve()
        case "worker":
            _configure("worker")
            return asyncio.run(_worker())
        case "migrate":
            return asyncio.run(_migrate(args.runtime_role))
        case "capabilities":
            return _capabilities()
        case "openapi":
            return _openapi(args.output)
        case "policy":
            match args.policy_command:
                case "validate":
                    return _policy_validate(args.path)
                case "publish":
                    text = args.path.read_text(encoding="utf-8")
                    return asyncio.run(_policy_publish(args.portfolio, text, args.activate, by))
                case "activate":
                    return asyncio.run(_policy_activate(args.portfolio, args.version, by))
                case "list":
                    return asyncio.run(_policy_list(args.portfolio))
        case "portfolio":
            return asyncio.run(_portfolio_create(args.slug, args.name, args.pms, by))
        case "endpoint":
            if args.endpoint_command == "add":
                return asyncio.run(
                    _endpoint_add(args.portfolio, args.channel, args.address, args.provider, by)
                )
            return asyncio.run(_endpoint_list(args.portfolio))
    raise AssertionError(f"unhandled command {args.command!r}")


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return _dispatch(args)
    except ConfigurationError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except PolicyInvalid as exc:
        for v in exc.violations:
            print(f"error: {v.path}: {v.message}", file=sys.stderr)
        return 1
    except (RelayError, ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
