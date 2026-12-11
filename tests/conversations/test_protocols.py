"""Static protocol conformance (checked by mypy) and the active-policy cache."""

from __future__ import annotations

from datetime import timedelta

import pytest

from relay.agent.responder import TransactionalEventAppend
from relay.conversations.context import PgContextAssembler
from relay.conversations.identity import PgIdentityResolver
from relay.conversations.policy_cache import ActivePolicyCache
from relay.conversations.protocols import (
    ContextAssembler,
    ConversationStore,
    IdentityResolver,
    InboundRouter,
)
from relay.conversations.router import PgInboundRouter
from relay.conversations.store import PgConversationStore
from relay.conversations.voice_host import CallObserver, VoiceCallHost
from relay.policy import store as policy_store
from relay.realtime.contracts import CallHandler, SessionObserver
from relay.storage.db import Database
from tests.conversations.support import EXAMPLE_POLICY, Seeded


def conformance(
    store: PgConversationStore,
    identity: PgIdentityResolver,
    assembler: PgContextAssembler,
    router: PgInboundRouter,
    host: VoiceCallHost,
    observer: CallObserver,
) -> tuple[object, ...]:
    """Never called: assigning to the protocol types makes mypy prove conformance."""
    s: ConversationStore = store
    t: TransactionalEventAppend = store
    i: IdentityResolver = identity
    c: ContextAssembler = assembler
    r: InboundRouter = router
    h: CallHandler = host
    o: SessionObserver = observer
    return (s, t, i, c, r, h, o)


@pytest.mark.postgres
async def test_text_replies_commit_events_with_the_outbox_row(db: Database) -> None:
    """The responder appends its reply events inside the outbox transaction only when the
    store offers ``append_in``; the production store must, or the atomic path is dead."""
    assert isinstance(PgConversationStore(db), TransactionalEventAppend)


@pytest.mark.postgres
async def test_active_policy_cache_ttl_and_immutable_versions(db: Database, seeded: Seeded) -> None:
    now = [0.0]
    cache = ActivePolicyCache(db, ttl=timedelta(seconds=30), monotonic=lambda: now[0])
    first = await cache.get_active(seeded.portfolio_id)
    assert first.version == seeded.policy_version

    changed = EXAMPLE_POLICY.read_text(encoding="utf-8").replace(
        "agent_name: Relay", "agent_name: Relay Two"
    )
    async with db.transaction() as conn:
        published, created = await policy_store.publish(
            conn, seeded.portfolio_id, changed, published_by="test", activate=True
        )
    assert created
    now[0] = 10.0
    assert (await cache.get_active(seeded.portfolio_id)).version == first.version
    now[0] = 31.0
    current = await cache.get_active(seeded.portfolio_id)
    assert current.version == published.version
    assert current.policy.conversation.agent_name == "Relay Two"

    pinned = await cache.get_version(seeded.portfolio_id, first.version)
    assert pinned.policy == first.policy
    assert await cache.get_version(seeded.portfolio_id, first.version) is pinned
