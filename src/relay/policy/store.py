"""Versioned policy storage.

Versions are immutable and numbered per portfolio. Publishing identical content (same
canonical hash) is idempotent and returns the existing version. Exactly one version per
portfolio is active (partial unique index). Maintenance workflows pin the version that was
active when they started, so a policy change never alters an in-flight request's rules.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from relay.domain.errors import NotFound, PolicyInvalid, PolicyViolation
from relay.policy.loader import load_policy_text, parse_policy, policy_document, policy_sha256
from relay.policy.model import Policy
from relay.storage.db import Connection


@dataclass(frozen=True, slots=True)
class PolicyVersion:
    portfolio_id: uuid.UUID
    version: int
    sha256: str
    policy: Policy
    published_by: str
    published_at: datetime
    is_active: bool


def _row_to_version(row: Any) -> PolicyVersion:
    return PolicyVersion(
        portfolio_id=row["portfolio_id"],
        version=int(row["version"]),
        sha256=str(row["sha256"]),
        policy=parse_policy(row["document"]),
        published_by=str(row["published_by"]),
        published_at=row["published_at"],
        is_active=bool(row["is_active"]),
    )


_COLUMNS = "portfolio_id, version, sha256, document, published_by, published_at, is_active"


async def publish(
    conn: Connection,
    portfolio_id: uuid.UUID,
    yaml_text: str,
    *,
    published_by: str,
    activate: bool,
) -> tuple[PolicyVersion, bool]:
    """Validate and store a policy document. Returns ``(version, created)``.

    Must run inside a transaction: the portfolio row is locked to serialize version
    numbering.
    """
    policy = load_policy_text(yaml_text)
    slug = await conn.fetchval("SELECT slug FROM portfolios WHERE id = $1 FOR UPDATE", portfolio_id)
    if slug is None:
        raise NotFound(f"portfolio {portfolio_id} does not exist")
    if policy.metadata.portfolio != slug:
        raise PolicyInvalid(
            [
                PolicyViolation(
                    "metadata.portfolio",
                    f"document is for portfolio {policy.metadata.portfolio!r}, not {slug!r}",
                )
            ]
        )
    digest = policy_sha256(policy)
    existing = await conn.fetchrow(
        f"SELECT {_COLUMNS} FROM policy_versions WHERE portfolio_id = $1 AND sha256 = $2",  # noqa: S608 - constant column list
        portfolio_id,
        digest,
    )
    created = existing is None
    if existing is None:
        version = await conn.fetchval(
            "SELECT COALESCE(MAX(version), 0) + 1 FROM policy_versions WHERE portfolio_id = $1",
            portfolio_id,
        )
        await conn.execute(
            """
            INSERT INTO policy_versions (portfolio_id, version, sha256, document, source_yaml,
                                         published_by)
            VALUES ($1, $2, $3, $4, $5, $6)
            """,
            portfolio_id,
            version,
            digest,
            policy_document(policy),
            yaml_text,
            published_by,
        )
    else:
        version = existing["version"]
    if activate:
        await activate_version(conn, portfolio_id, int(version), activated_by=published_by)
    return await get_version(conn, portfolio_id, int(version)), created


async def activate_version(
    conn: Connection, portfolio_id: uuid.UUID, version: int, *, activated_by: str
) -> None:
    """Make ``version`` the active policy. Must run inside a transaction."""
    exists = await conn.fetchval(
        "SELECT 1 FROM policy_versions WHERE portfolio_id = $1 AND version = $2",
        portfolio_id,
        version,
    )
    if exists is None:
        raise NotFound(f"policy version {version} does not exist for portfolio {portfolio_id}")
    await conn.execute(
        "UPDATE policy_versions SET is_active = false WHERE portfolio_id = $1 AND is_active",
        portfolio_id,
    )
    await conn.execute(
        """
        UPDATE policy_versions SET is_active = true, activated_at = now(), activated_by = $3
        WHERE portfolio_id = $1 AND version = $2
        """,
        portfolio_id,
        version,
        activated_by,
    )


async def get_version(conn: Connection, portfolio_id: uuid.UUID, version: int) -> PolicyVersion:
    row = await conn.fetchrow(
        f"SELECT {_COLUMNS} FROM policy_versions WHERE portfolio_id = $1 AND version = $2",  # noqa: S608 - constant column list
        portfolio_id,
        version,
    )
    if row is None:
        raise NotFound(f"policy version {version} does not exist for portfolio {portfolio_id}")
    return _row_to_version(row)


async def get_active(conn: Connection, portfolio_id: uuid.UUID) -> PolicyVersion:
    row = await conn.fetchrow(
        f"SELECT {_COLUMNS} FROM policy_versions WHERE portfolio_id = $1 AND is_active",  # noqa: S608 - constant column list
        portfolio_id,
    )
    if row is None:
        raise NotFound(f"portfolio {portfolio_id} has no active policy")
    return _row_to_version(row)
