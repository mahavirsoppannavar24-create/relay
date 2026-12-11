"""Read-through cache of published policy versions for the conversation paths.

Voice and text sessions read the *active* version at conversation start; requests keep the
version they started with. Looking it up on every inbound message or call would put a
database round trip and a full pydantic validation of the policy document on the hot path,
so the active version is cached per portfolio for a short TTL. Versions themselves are immutable, so
``get_version`` caches without expiry.

Staleness bound: after an operator activates a new version, a replica keeps serving the
previous one for at most ``ttl`` (or until ``invalidate`` is called, e.g. from a
``policy`` change notification). That is the documented propagation delay of activation.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta

from relay.policy import store as policy_store
from relay.policy.store import PolicyVersion
from relay.storage.db import Database


@dataclass(frozen=True, slots=True)
class _Entry:
    value: PolicyVersion
    loaded_at: float


class ActivePolicyCache:
    def __init__(
        self,
        db: Database,
        *,
        ttl: timedelta = timedelta(seconds=30),
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._db = db
        self._ttl = ttl.total_seconds()
        self._monotonic = monotonic
        self._active: dict[uuid.UUID, _Entry] = {}
        self._versions: dict[tuple[uuid.UUID, int], PolicyVersion] = {}
        # One lock per portfolio: concurrent misses for the same portfolio load once instead
        # of stampeding the database after the TTL expires.
        self._locks: dict[uuid.UUID, asyncio.Lock] = {}

    async def get_active(self, portfolio_id: uuid.UUID) -> PolicyVersion:
        """The active policy and its version number. Raises ``NotFound`` when the portfolio
        has no active policy (callers treat that as a configuration error)."""
        entry = self._active.get(portfolio_id)
        if entry is not None and self._fresh(entry):
            return entry.value
        lock = self._locks.setdefault(portfolio_id, asyncio.Lock())
        async with lock:
            entry = self._active.get(portfolio_id)
            if entry is not None and self._fresh(entry):
                return entry.value
            async with self._db.acquire() as conn:
                version = await policy_store.get_active(conn, portfolio_id)
            self._active[portfolio_id] = _Entry(version, self._monotonic())
            self._versions.setdefault((portfolio_id, version.version), version)
            return version

    async def get_version(self, portfolio_id: uuid.UUID, version: int) -> PolicyVersion:
        key = (portfolio_id, version)
        cached = self._versions.get(key)
        if cached is not None:
            return cached
        async with self._db.acquire() as conn:
            loaded = await policy_store.get_version(conn, portfolio_id, version)
        # ``is_active`` in the cached value reflects load time only; immutability applies to
        # the document, which is what callers use.
        return self._versions.setdefault(key, loaded)

    def invalidate(self, portfolio_id: uuid.UUID | None = None) -> None:
        if portfolio_id is None:
            self._active.clear()
        else:
            self._active.pop(portfolio_id, None)

    def _fresh(self, entry: _Entry) -> bool:
        return self._monotonic() - entry.loaded_at < self._ttl


__all__ = ["ActivePolicyCache"]
