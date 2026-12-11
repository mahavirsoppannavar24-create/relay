"""Forward-only SQL migrations.

Files live in ``relay/storage/migrations`` as ``NNNN_name.sql`` with contiguous versions
starting at 1. Each file is applied in its own transaction and recorded with its SHA-256;
a checksum mismatch on an already-applied version is a hard error (edited history).
Concurrent runners (several replicas starting at once) serialize on an advisory lock.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from importlib import resources

from relay.domain.errors import RelayError
from relay.storage.db import Connection

_FILENAME = re.compile(r"^(\d{4})_([a-z0-9_]+)\.sql$")
_LOCK_KEY = 0x52454C4159  # "RELAY"


class MigrationError(RelayError):
    code = "migration_error"


@dataclass(frozen=True, slots=True)
class Migration:
    version: int
    name: str
    sql: str

    @property
    def checksum(self) -> str:
        return hashlib.sha256(self.sql.encode()).hexdigest()


def discover_migrations() -> list[Migration]:
    root = resources.files("relay.storage.migrations")
    found: list[Migration] = []
    for entry in root.iterdir():
        m = _FILENAME.match(entry.name)
        if m:
            found.append(Migration(int(m.group(1)), m.group(2), entry.read_text(encoding="utf-8")))
    found.sort(key=lambda mig: mig.version)
    for expected, mig in enumerate(found, start=1):
        if mig.version != expected:
            raise MigrationError(f"migration versions must be contiguous; expected {expected:04d}")
    return found


async def applied_versions(conn: Connection) -> dict[int, str]:
    exists = await conn.fetchval("SELECT to_regclass('public.schema_migrations') IS NOT NULL")
    if not exists:
        return {}
    rows = await conn.fetch("SELECT version, checksum FROM schema_migrations ORDER BY version")
    return {int(r["version"]): str(r["checksum"]) for r in rows}


async def apply_migrations(conn: Connection, *, target: int | None = None) -> list[Migration]:
    """Apply pending migrations up to ``target`` (default: latest). Returns those applied."""
    migrations = discover_migrations()
    applied: list[Migration] = []
    await conn.execute("SELECT pg_advisory_lock($1)", _LOCK_KEY)
    try:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version    integer PRIMARY KEY,
                name       text NOT NULL,
                checksum   text NOT NULL,
                applied_at timestamptz NOT NULL DEFAULT now()
            )
            """
        )
        done = await applied_versions(conn)
        unknown = sorted(set(done) - {m.version for m in migrations})
        if unknown:
            raise MigrationError(f"database has migrations unknown to this build: {unknown}")
        for mig in migrations:
            if mig.version in done:
                if done[mig.version] != mig.checksum:
                    raise MigrationError(
                        f"migration {mig.version:04d}_{mig.name} was modified after being applied"
                    )
                continue
            if target is not None and mig.version > target:
                break
            async with conn.transaction():
                await conn.execute(mig.sql)
                await conn.execute(
                    "INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3)",
                    mig.version,
                    mig.name,
                    mig.checksum,
                )
            applied.append(mig)
    finally:
        await conn.execute("SELECT pg_advisory_unlock($1)", _LOCK_KEY)
    return applied


APPEND_ONLY_TABLES = ("conversation_events", "audit_log", "decisions")
"""Tables the runtime role may read and append to, never change or remove rows from."""
_ROLE_NAME = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


async def grant_runtime_role(conn: Connection, role: str, *, password: str | None) -> bool:
    """Create or update the role the API and worker connect as, and (re)grant its privileges.

    The migrating role owns every table; the runtime role owns none. A table owner can
    disable triggers and truncate, so append-only guarantees (``APPEND_ONLY_TABLES``) only
    hold against a role that is not the owner and holds no TRUNCATE, UPDATE or DELETE
    privilege on them. Grants are recomputed from scratch on every run, so tables added by
    later migrations are covered once ``relay migrate --runtime-role`` runs after them.

    ``password`` sets the role's password (created with LOGIN if missing); ``None`` requires
    the role to exist already. Returns whether the role was created."""
    if not _ROLE_NAME.match(role):
        raise MigrationError(f"invalid runtime role name {role!r}")
    owner = await conn.fetchval("SELECT current_user")
    if role == owner:
        raise MigrationError("the runtime role must not be the role that owns the schema")
    exists = bool(await conn.fetchval("SELECT 1 FROM pg_roles WHERE rolname = $1", role))
    if not exists and password is None:
        raise MigrationError(f"runtime role {role!r} does not exist and no password was given")
    async with conn.transaction():
        if password is not None:
            verb = "ALTER" if exists else "CREATE"
            # Utility statements take no bind parameters; format() quotes both values.
            statement = await conn.fetchval(
                "SELECT format('%s ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
                "NOINHERIT PASSWORD %L', $1::text, $2::text, $3::text)",
                verb,
                role,
                password,
            )
            await conn.execute(statement)
        database = await conn.fetchval("SELECT current_database()")
        ident = await conn.fetchval("SELECT quote_ident($1)", role)
        db_ident = await conn.fetchval("SELECT quote_ident($1)", database)
        await conn.execute(f"GRANT CONNECT ON DATABASE {db_ident} TO {ident}")
        await conn.execute(f"GRANT USAGE ON SCHEMA public TO {ident}")
        await conn.execute(f"REVOKE ALL ON ALL TABLES IN SCHEMA public FROM {ident}")
        await conn.execute(
            f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {ident}"
        )
        tables = ", ".join(APPEND_ONLY_TABLES)
        await conn.execute(f"REVOKE UPDATE, DELETE ON {tables} FROM {ident}")
        await conn.execute(f"REVOKE INSERT, UPDATE, DELETE ON schema_migrations FROM {ident}")
        await conn.execute(f"GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO {ident}")
    return not exists
