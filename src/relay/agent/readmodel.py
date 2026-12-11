"""Read access the agent needs beyond the conversation log: a caller's open maintenance
requests and the scheduling questions still waiting for their answer.

Both come from tables written by other components (request projections by workflow
activities, pending prompts by the scheduling activity); the agent only reads them. The
protocols keep the tools testable without PostgreSQL; ``PgAgentReadModel`` is the production
implementation.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from typing import Any, Protocol

from relay.conversations.protocols import PromptSummary, RequestSummary
from relay.domain.enums import RequestStage, Severity
from relay.storage.db import Database

MAX_OPEN_REQUESTS = 20
MAX_OPEN_PROMPTS = 10


OpenPrompt = PromptSummary
"""The agent reads prompts in the shape the conversation context carries them."""


class OpenRequestReader(Protocol):
    async def open_requests(
        self, *, portfolio_id: uuid.UUID, party_id: uuid.UUID | None, unit_ref: str | None
    ) -> Sequence[RequestSummary]:
        """Open (not closed) requests reported by ``party_id`` or concerning ``unit_ref``,
        most recently updated first. Both ``None`` returns nothing."""
        ...


class OpenPromptReader(Protocol):
    async def open_prompts(
        self, *, portfolio_id: uuid.UUID, party_id: uuid.UUID
    ) -> Sequence[OpenPrompt]:
        """Unresolved, unexpired prompts addressed to ``party_id``, newest first."""
        ...


def option_label(option: object) -> str:
    """Render one stored prompt option. The scheduling activity stores windows as objects;
    a ``label`` wins, else ``start``-``end``; anything else is shown as text."""
    if isinstance(option, dict):
        label = option.get("label")
        if isinstance(label, str) and label.strip():
            return label.strip()
        start, end = option.get("start"), option.get("end")
        if isinstance(start, str) and isinstance(end, str):
            return f"{start} to {end}"
    if isinstance(option, str):
        return option
    return str(option)


class PgAgentReadModel:
    """``OpenRequestReader`` and ``OpenPromptReader`` over the PostgreSQL projections."""

    def __init__(self, database: Database) -> None:
        self._db = database

    async def open_requests(
        self, *, portfolio_id: uuid.UUID, party_id: uuid.UUID | None, unit_ref: str | None
    ) -> Sequence[RequestSummary]:
        if party_id is None and unit_ref is None:
            return ()
        async with self._db.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT id, title, category, severity, stage, scheduled_start,
                       assigned_vendor_ref, updated_at
                FROM maintenance_requests
                WHERE portfolio_id = $1 AND closed_at IS NULL
                  AND (tenant_party_id = $2 OR unit_ref = $3)
                ORDER BY updated_at DESC
                LIMIT $4
                """,
                portfolio_id,
                party_id,
                unit_ref,
                MAX_OPEN_REQUESTS,
            )
        out: list[RequestSummary] = []
        for row in rows:
            summary = _request_summary(row)
            if summary is not None and not summary.stage.is_terminal:
                out.append(summary)
        return out

    async def open_prompts(
        self, *, portfolio_id: uuid.UUID, party_id: uuid.UUID
    ) -> Sequence[OpenPrompt]:
        async with self._db.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT id, request_id, kind, code, options, expires_at
                FROM pending_prompts
                WHERE portfolio_id = $1 AND party_id = $2
                  AND resolved_at IS NULL AND expires_at > now()
                ORDER BY created_at DESC
                LIMIT $3
                """,
                portfolio_id,
                party_id,
                MAX_OPEN_PROMPTS,
            )
        return [
            OpenPrompt(
                prompt_id=row["id"],
                request_id=row["request_id"],
                kind=row["kind"],
                options=tuple(option_label(o) for o in (row["options"] or [])),
                expires_at=row["expires_at"],
                code=row["code"],
            )
            for row in rows
        ]


def _request_summary(row: Any) -> RequestSummary | None:
    try:
        stage = RequestStage(row["stage"])
        severity = Severity(row["severity"])
    except ValueError:
        # A stage written by a newer workflow version: skip rather than mislabel it.
        return None
    return RequestSummary(
        request_id=row["id"],
        title=row["title"],
        category=row["category"],
        severity=severity,
        stage=stage,
        scheduled_start=row["scheduled_start"],
        # The projection stores only the vendor's external reference; names are not shown.
        vendor_name=None,
        updated_at=row["updated_at"],
    )
