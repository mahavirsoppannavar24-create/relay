"""The worker process (``relay worker``): one supervisor over every background loop.

Loops (each safe to run on several replicas at once -- Temporal distributes workflow and
activity tasks; the database loops claim rows with ``FOR UPDATE SKIP LOCKED`` and leases):

* ``temporal``  -- the Temporal worker hosting the maintenance workflow and its activities;
* ``outbox``    -- ``OutboxDispatcher.run_forever`` (only if at least one deliverer is
  configured; otherwise rows stay pending and the missing capability is logged);
* ``inbox``     -- ``InboxProcessor.run`` (inbound SMS/e-mail routing);
* ``summaries`` -- rolling conversation summaries (only if a dialogue model is configured);
* ``reaper``    -- closes call sessions abandoned by a crashed API replica and sends the
  dropped-call follow-up;
* ``delivery-coverage`` -- only when some outbox channel has no deliverer: reports on-call
  routes of active policies that cannot be delivered and the rows waiting on them.

Supervision: all loops run in one ``TaskGroup``. A loop that raises (or returns while the
process is not stopping) is restarted after an exponential backoff with jitter, reset once
the loop has stayed up for a while, so one failing dependency (Temporal unreachable,
database restarting) neither kills the other loops nor spins. ``stop`` (SIGTERM/SIGINT)
makes every loop finish its current unit of work and return; the Temporal worker shuts down
gracefully (in-flight activities complete or are retried elsewhere).
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
import random
from collections.abc import Awaitable, Callable, Collection, Sequence
from dataclasses import dataclass
from datetime import timedelta

from temporalio.client import Client

from relay.app.wiring import (
    Overrides,
    Runtime,
    build_deliverers,
    build_dispatcher,
    build_runtime,
    connect_temporal,
    worker_identity,
)
from relay.config.settings import Settings
from relay.conversations.router import InboxProcessor, InboxSettings
from relay.conversations.voice_host import reap_stale_calls
from relay.domain.enums import OutboxChannel
from relay.domain.errors import CapabilityUnavailable, ProviderError
from relay.integrations.delivery.coverage import active_policy_gaps, undeliverable
from relay.observability import names
from relay.observability.instruments import gauge
from relay.realtime.contracts import VoiceSessionConfig
from relay.workflows.maintenance.activities import DatabasePolicySource, MaintenanceActivities
from relay.workflows.maintenance.worker import build_worker

log = logging.getLogger(__name__)

StopEvent = asyncio.Event
LoopFn = Callable[[StopEvent], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class Loop:
    name: str
    run: LoopFn


@dataclass(frozen=True, slots=True)
class Backoff:
    base_s: float = 1.0
    max_s: float = 60.0
    healthy_after_s: float = 120.0
    """A loop that ran at least this long before failing starts its backoff afresh."""

    def delay(self, failures: int, rng: random.Random) -> float:
        raw = min(self.max_s, self.base_s * 2 ** max(0, failures - 1))
        return float(raw) * rng.uniform(0.5, 1.0)


@dataclass
class LoopStats:
    starts: int = 0
    failures: int = 0


async def _wait(stop: StopEvent, seconds: float) -> None:
    with contextlib.suppress(TimeoutError):
        async with asyncio.timeout(seconds):
            await stop.wait()


async def _supervised(
    loop: Loop, stop: StopEvent, backoff: Backoff, stats: LoopStats, rng: random.Random
) -> None:
    consecutive = 0
    clock = asyncio.get_running_loop()
    while not stop.is_set():
        stats.starts += 1
        started = clock.time()
        try:
            await loop.run(stop)
            if stop.is_set():
                return
            log.error("worker loop exited unexpectedly", extra={"loop": loop.name})
        except Exception as exc:
            log.exception(
                "worker loop failed", extra={"loop": loop.name, "error": type(exc).__name__}
            )
        stats.failures += 1
        if clock.time() - started >= backoff.healthy_after_s:
            consecutive = 0
        consecutive += 1
        delay = backoff.delay(consecutive, rng)
        log.info("restarting worker loop", extra={"loop": loop.name, "delay_s": round(delay, 2)})
        await _wait(stop, delay)


async def supervise(
    loops: Sequence[Loop],
    stop: StopEvent,
    *,
    backoff: Backoff | None = None,
    rng: random.Random | None = None,
) -> dict[str, LoopStats]:
    """Run ``loops`` until ``stop`` is set and every loop has returned."""
    stats = {loop.name: LoopStats() for loop in loops}
    b = backoff or Backoff()
    r = rng or random.Random()  # noqa: S311 - backoff jitter, not security
    async with asyncio.TaskGroup() as tg:
        for loop in loops:
            tg.create_task(_supervised(loop, stop, b, stats[loop.name], r), name=loop.name)
    return stats


def periodic(name: str, interval_s: float, step: Callable[[], Awaitable[None]]) -> Loop:
    """A loop running ``step`` every ``interval_s``. A failing step propagates to the
    supervisor (which logs and backs off) rather than being retried in a tight loop."""

    async def run(stop: StopEvent) -> None:
        while not stop.is_set():
            await step()
            await _wait(stop, interval_s)

    return Loop(name, run)


# --- the concrete loops ----------------------------------------------------------------------


def temporal_loop(rt: Runtime) -> Loop:
    settings = rt.settings

    async def run(stop: StopEvent) -> None:
        client: Client = rt.overrides.temporal_client or await connect_temporal(
            settings.temporal, lazy=False
        )
        activities = MaintenanceActivities(
            rt.db, policies=DatabasePolicySource(rt.db), pms=rt.pms, classifier=rt.classifier
        )
        worker = build_worker(client, activities, task_queue=settings.temporal.task_queue)
        running = asyncio.create_task(worker.run(), name="temporal-worker")
        stopping = asyncio.create_task(stop.wait())
        try:
            await asyncio.wait({running, stopping}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            stopping.cancel()
        if not running.done():
            await worker.shutdown()
        await running  # re-raises a worker failure for the supervisor

    return Loop("temporal", run)


def summary_loop(rt: Runtime, *, interval_s: float = 60.0, batch: int = 20) -> Loop:
    keep_recent, min_new = 12, 8

    async def step() -> None:
        ids = await rt.store.conversations_needing_summary(
            min_new_events=keep_recent + min_new, limit=batch
        )
        for conversation_id in ids:
            try:
                await rt.assembler.refresh_summary(
                    conversation_id, keep_recent_events=keep_recent, min_new_events=min_new
                )
            except (ProviderError, CapabilityUnavailable) as exc:
                # The model is unavailable or overloaded; summaries are an optimisation, so
                # wait for the next cycle instead of hammering the provider.
                log.warning(
                    "summary refresh deferred",
                    extra={"conversation_id": str(conversation_id), "error": exc.code},
                )
                return

    return periodic("summaries", interval_s, step)


def reaper_loop(rt: Runtime, *, interval_s: float = 60.0, limit: int = 100) -> Loop:
    config = rt.overrides.session_config or VoiceSessionConfig()
    # Must exceed the longest possible call, or a live call would be closed under it.
    max_age = timedelta(seconds=config.max_call_s + 900)

    async def step() -> None:
        while True:
            reaped = await reap_stale_calls(
                rt.db, rt.clock.now(), max_age, policies=rt.policies, limit=limit
            )
            if reaped:
                log.info("stale call sessions closed", extra={"outcome": str(len(reaped))})
            if len(reaped) < limit:
                return

    return periodic("reaper", interval_s, step)


def inbox_settings(max_pool: int) -> InboxSettings:
    """Inbox settings sized to the connection pool. A claimed batch is routed concurrently
    and every route takes database connections; with a small ``RELAY_DATABASE__MAX_POOL``
    the default batch would hold the pool and starve the outbox dispatcher -- the loop that
    sends pages. At most half the pool goes to inbound routing."""
    default = InboxSettings()
    return dataclasses.replace(default, batch_size=max(1, min(default.batch_size, max_pool // 2)))


def coverage_loop(
    rt: Runtime, unavailable: Collection[OutboxChannel], *, interval_s: float = 60.0
) -> Loop:
    """Make outbound messages that nothing can deliver visible.

    Logs, at error level, every on-call contact of an active policy routed to a channel
    without a deliverer (a policy activated later is reported on the next pass), and
    publishes ``relay.outbox.undeliverable`` per channel, logging an error when rows are
    waiting on such a channel (see ``relay.integrations.delivery.coverage``)."""
    reported: set[tuple[str, int, str, str]] = set()
    channels = sorted(unavailable, key=lambda c: c.value)

    async def step() -> None:
        async with rt.db.acquire() as conn:
            gaps = await active_policy_gaps(conn, channels)
            waiting = await undeliverable(conn, channels)
        for gap in gaps:
            key = (gap.portfolio, gap.policy_version, gap.contact, gap.channel.value)
            if key not in reported:
                reported.add(key)
                log.error(
                    "emergency route without a deliverer",
                    extra={"outcome": gap.describe(), "channel": gap.channel.value},
                )
        totals = dict.fromkeys(channels, 0)
        for row in waiting:
            totals[row.channel] += row.pending
        for channel, pending in totals.items():
            gauge(names.M_OUTBOX_UNDELIVERABLE).set(pending, {names.ATTR_CHANNEL: channel.value})
            if pending:
                log.error(
                    "outbound messages waiting on a channel with no deliverer",
                    extra={"channel": channel.value, "outcome": str(pending)},
                )

    return periodic("delivery-coverage", interval_s, step)


def build_loops(rt: Runtime) -> tuple[list[Loop], list[Callable[[], Awaitable[None]]]]:
    loops: list[Loop] = []
    if rt.temporal is not None or rt.overrides.temporal_client is not None:
        loops.append(temporal_loop(rt))
    else:
        log.warning("Temporal is not configured; the workflow worker is not running")
    delivery = build_deliverers(rt.settings, rt.overrides)
    for capability, reason in sorted(delivery.unavailable.items()):
        log.warning("delivery channel unavailable", extra={"outcome": f"{capability}: {reason}"})
    dispatcher = build_dispatcher(rt, delivery)
    if dispatcher is not None:
        loops.append(Loop("outbox", dispatcher.run_forever))
    unavailable = set(OutboxChannel) - set(delivery.deliverers)
    if unavailable:
        loops.append(coverage_loop(rt, unavailable))
    inbox = InboxProcessor(
        rt.db,
        rt.router,
        owner=worker_identity("inbox"),
        settings=rt.overrides.inbox or inbox_settings(rt.settings.database.max_pool),
    )
    loops.append(Loop("inbox", inbox.run))
    if rt.dialogue_available:
        loops.append(summary_loop(rt))
    loops.append(reaper_loop(rt))
    return loops, delivery.closers


async def run_worker(
    settings: Settings,
    stop: StopEvent,
    *,
    overrides: Overrides | None = None,
    backoff: Backoff | None = None,
) -> dict[str, LoopStats]:
    rt = await build_runtime(settings, role="worker", overrides=overrides)
    closers: list[Callable[[], Awaitable[None]]] = []
    try:
        loops, closers = build_loops(rt)
        log.info("worker started", extra={"outcome": ",".join(loop.name for loop in loops)})
        return await supervise(loops, stop, backoff=backoff)
    finally:
        for close in closers:
            with contextlib.suppress(Exception):
                await close()
        await rt.aclose()


__all__ = [
    "Backoff",
    "Loop",
    "LoopStats",
    "build_loops",
    "coverage_loop",
    "inbox_settings",
    "periodic",
    "reaper_loop",
    "run_worker",
    "summary_loop",
    "supervise",
    "temporal_loop",
]
