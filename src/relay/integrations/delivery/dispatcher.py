"""Outbox dispatcher: claims outbox rows, hands them to deliverers, records outcomes.

State machine (``outbox.status``)::

    pending --claim--> in_flight --success------------------> sent --callback--> delivered
                          |  \\--retryable--> pending (backoff) | dead (attempts exhausted)
                          |  \\--permanent--> dead
                          |  \\--ambiguous--> unknown
                          '--lease expired (crash)--> unknown
    unknown --reconcile--> sent            (provider has a record of the message)
                       --> pending         (absence confirmed after the reconcile window, or
                                            the provider deduplicates resends by itself)
                       --> dead            (no way to tell and the policy forbids a blind
                                            resend, or the provider stayed unreachable for
                                            the whole window)

Guarantees and the mechanisms behind them:

* **No double delivery from concurrent dispatchers.** Rows are claimed with
  ``FOR UPDATE SKIP LOCKED`` and moved to ``in_flight`` with a lease in the same statement,
  so exactly one dispatcher holds a row at a time.
* **Fencing.** Every claim increments ``attempts``; ``(lease_owner, attempts)`` is the fencing
  token. A completion whose token no longer matches (its lease expired, the row was reaped to
  ``unknown`` and possibly re-claimed) changes nothing. The single exception is a positive
  receipt for a row that is still ``unknown``: proof of acceptance resolves the ambiguity no
  matter who observed it.
* **Ambiguity is never resolved by guessing.** A send that may have reached the provider
  (timeout after the request was written, connection lost mid-exchange, gateway 502/504, a
  crash while ``in_flight``) goes to ``unknown``. For providers that deduplicate resends by
  themselves (``idempotent_retries``) the row is simply retried. Otherwise the dispatcher
  asks the provider (``find_previous_delivery``) and only concludes "not sent" once the
  provider has had no record of the message for ``reconcile_window_s``; the window is longer
  than any delivery attempt (lease) so a slow attempt cannot land after absence was
  concluded. If the provider has no way to tell, the configured ``unverifiable`` policy
  decides: ``retry_once`` resends once and sets ``duplicate_risk`` on the row (a second
  ambiguity on that row goes to ``dead``), ``dead`` surfaces the row to operators.
* **Unknown since.** ``unknown_since`` is set on every transition into ``unknown`` and
  cleared on every transition the dispatcher makes out of it; the reconciliation window is
  measured from it, so other writers touching the row (``updated_at``) cannot extend it.
* **Slow work cannot hold up urgent rows.** ``run_forever`` runs two independent loops.
  The delivery loop is a worker pool: it claims whenever a slot is free instead of waiting
  for a whole batch, so one hung delivery occupies one slot, not the dispatcher; and
  ``urgent_slots`` extra slots only ever take urgent rows (pages, emergency guidance), so a
  pool saturated by a degraded provider still delivers pages within one poll interval. The
  maintenance loop reaps expired leases and reconciles ``unknown`` rows, up to
  ``reconcile_concurrency`` provider lookups in parallel, without ever delaying a claim.

Timestamps written by the dispatcher come from the injected ``Clock`` so that the retry
schedule is testable; rows enqueued by producers use the database clock, so the two must be
NTP-synchronised in production (a skew only shifts when a row becomes eligible).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Literal

from opentelemetry import trace
from pydantic import ValidationError

from relay.domain.clock import Clock, SystemClock
from relay.domain.enums import OutboxChannel, OutboxStatus
from relay.domain.errors import CapabilityUnavailable, ProviderError, RateLimited
from relay.integrations.delivery.protocol import (
    PAYLOAD_TYPES,
    Deliverer,
    DeliveryReceipt,
    OutboxItem,
)
from relay.observability import names
from relay.observability.instruments import counter, latency_histogram, tracer
from relay.storage.db import Connection, Database
from relay.storage.notify import Change, ChangeKind, notify_change

log = logging.getLogger(__name__)

"""Sticky ``last_error`` prefix of a row that was resent without proof that the earlier
attempt failed. Kept on every later transition so the row is never blindly resent twice."""

STATUS_CALLBACK_PATH = "/webhooks/twilio/sms-status"

_MAX_ERROR_CHARS = 1000


def status_callback_url(public_base_url: str, outbox_id: uuid.UUID) -> str:
    return f"{public_base_url.rstrip('/')}{STATUS_CALLBACK_PATH}?outbox_id={outbox_id}"


def backoff_delay(attempts: int, *, base_s: float, cap_s: float, rng: random.Random) -> float:
    """Delay before attempt ``attempts + 1``: exponential, capped, "equal jitter".

    Half of the exponential step is fixed and half random, so retries of many rows that
    failed together spread out while every row still waits at least half the step.
    """
    step = min(cap_s, base_s * (2.0 ** max(0, attempts - 1)))
    return step / 2 + rng.uniform(0, step / 2)


@dataclass(frozen=True, slots=True)
class DispatcherConfig:
    lease_s: float = 90.0
    batch_size: int = 20
    poll_interval_s: float = 1.0
    deliver_timeout_s: float = 60.0
    """Hard bound on one ``deliver`` call; must be shorter than the lease."""
    backoff_base_s: float = 5.0
    backoff_cap_s: float = 900.0
    reconcile_delay_s: float = 20.0
    """First reconciliation check after an ambiguous send (gives status callbacks time)."""
    reconcile_interval_s: float = 60.0
    reconcile_window_s: float = 900.0
    """How long the provider must show no record (or stay unreachable) before the
    dispatcher acts on the ambiguity. Must exceed the lease."""
    reconcile_timeout_s: float = 30.0
    reconcile_concurrency: int = 8
    """Provider lookups run in parallel while reconciling one batch of ``unknown`` rows."""
    urgent_slots: int = 4
    """Delivery slots reserved for urgent rows, on top of ``batch_size`` general slots."""
    unverifiable: Literal["retry_once", "dead"] = "retry_once"

    def __post_init__(self) -> None:
        problems = []
        if self.deliver_timeout_s >= self.lease_s:
            problems.append("deliver_timeout_s must be shorter than lease_s")
        if self.reconcile_timeout_s >= self.lease_s:
            problems.append("reconcile_timeout_s must be shorter than lease_s")
        if self.reconcile_window_s <= self.lease_s:
            problems.append("reconcile_window_s must exceed lease_s")
        if self.batch_size < 1:
            problems.append("batch_size must be positive")
        if self.reconcile_concurrency < 1:
            problems.append("reconcile_concurrency must be positive")
        if self.urgent_slots < 1:
            problems.append("urgent_slots must be positive")
        if problems:
            raise ValueError("; ".join(problems))


@dataclass(frozen=True, slots=True)
class Claimed:
    """A row held under this dispatcher's lease."""

    item: OutboxItem
    attempts: int
    max_attempts: int
    lease_owner: str
    lease_expires_at: datetime
    last_error: str | None
    unknown_since: datetime | None
    duplicate_risk: bool


@dataclass(slots=True)
class CycleStats:
    reaped: int = 0
    reconciled: int = 0
    claimed: int = 0
    outcomes: dict[str, int] = field(default_factory=dict)

    @property
    def did_work(self) -> bool:
        return bool(self.reaped or self.reconciled or self.claimed)

    def count(self, outcome: str) -> None:
        self.outcomes[outcome] = self.outcomes.get(outcome, 0) + 1


def _truncate(text: str) -> str:
    return text if len(text) <= _MAX_ERROR_CHARS else text[: _MAX_ERROR_CHARS - 3] + "..."


_REAPED_ERROR = (
    "'lease of ' || o.lease_owner || ' expired during attempt ' || o.attempts"
    " || '; outcome unknown'"
)


class OutboxDispatcher:
    def __init__(
        self,
        db: Database,
        deliverers: Mapping[OutboxChannel, Deliverer],
        *,
        worker_id: str,
        config: DispatcherConfig | None = None,
        clock: Clock | None = None,
        public_base_url: str | None = None,
        rng: random.Random | None = None,
    ) -> None:
        if not deliverers:
            raise ValueError("an outbox dispatcher needs at least one deliverer")
        for channel, deliverer in deliverers.items():
            if deliverer.channel != channel:
                raise ValueError(f"deliverer for {channel} reports channel {deliverer.channel}")
        self._db = db
        self._deliverers = dict(deliverers)
        # The process-unique suffix keeps two processes configured with the same name from
        # sharing fencing tokens.
        self._worker_id = f"{worker_id}/{uuid.uuid4().hex[:8]}"
        self._cfg = config or DispatcherConfig()
        self._clock = clock or SystemClock()
        self._public_base_url = public_base_url.rstrip("/") if public_base_url else None
        self._rng = rng or random.Random()  # noqa: S311 - retry jitter, not security
        self._channels = [c.value for c in self._deliverers]
        self._idempotent_channels = [
            c.value for c, d in self._deliverers.items() if d.idempotent_retries
        ]

    @property
    def worker_id(self) -> str:
        return self._worker_id

    # ------------------------------------------------------------------ worker loop

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        """Dispatch until ``stop_event`` is set. Deliveries already started are completed;
        a failure of one cycle (e.g. the database is briefly unavailable) is logged and the
        loop backs off instead of exiting."""
        async with asyncio.TaskGroup() as tg:
            tg.create_task(self._delivery_loop(stop_event))
            tg.create_task(self._maintenance_loop(stop_event))

    async def run_once(self) -> CycleStats:
        """One sequential pass (reap, reconcile, claim one batch, deliver it). For tests and
        tooling; ``run_forever`` runs the same steps as independent loops."""
        stats = CycleStats()
        stats.reaped = await self.reap_expired_leases()
        stats.reconciled = await self.reconcile_unknown(stats)
        claimed = await self.claim()
        stats.claimed = len(claimed)
        if claimed:
            async with asyncio.TaskGroup() as tg:
                for c in claimed:
                    tg.create_task(self._deliver_guarded(c, stats))
        return stats

    async def _wait(
        self, stop: asyncio.Event, wait_s: float, tasks: set[asyncio.Task[None]]
    ) -> None:
        """Sleep until ``wait_s`` elapsed, ``stop``, or (if given) the first finished delivery."""
        stopper = asyncio.ensure_future(stop.wait())
        try:
            await asyncio.wait(
                {stopper, *tasks}, timeout=wait_s, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            stopper.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await stopper

    def _backoff(self, failures: int) -> float:
        return float(self._cfg.poll_interval_s * 2.0 ** min(failures, 5))

    async def _delivery_loop(self, stop: asyncio.Event) -> None:
        stats = CycleStats()  # a finite set of outcome labels; counts are informational
        general: set[asyncio.Task[None]] = set()
        urgent: set[asyncio.Task[None]] = set()
        failures = 0
        async with asyncio.TaskGroup() as tg:

            def start(claimed: list[Claimed], pool: set[asyncio.Task[None]]) -> None:
                for c in claimed:
                    task = tg.create_task(self._deliver_guarded(c, stats))
                    pool.add(task)
                    task.add_done_callback(pool.discard)

            while not stop.is_set():
                saturated = False
                try:
                    # Urgent-only slots first: they are the guarantee that pages are never
                    # queued behind slow deliveries.
                    free = self._cfg.urgent_slots - len(urgent)
                    if free > 0:
                        claimed = await self.claim(free, urgent_only=True)
                        start(claimed, urgent)
                        saturated |= len(claimed) == free
                    free = self._cfg.batch_size - len(general)
                    if free > 0:
                        claimed = await self.claim(free)
                        start(claimed, general)
                        saturated |= len(claimed) == free
                    failures = 0
                except Exception:
                    failures += 1
                    log.exception("outbox dispatcher claim failed", extra={"failures": failures})
                if failures:
                    await self._wait(stop, self._backoff(failures), set())
                elif saturated:
                    # More rows may be ready; claim again as soon as a slot frees up.
                    await self._wait(stop, self._cfg.poll_interval_s, general | urgent)
                else:
                    await self._wait(stop, self._cfg.poll_interval_s, set())
        # Leaving the TaskGroup waited for every delivery already started.

    async def _maintenance_loop(self, stop: asyncio.Event) -> None:
        failures = 0
        while not stop.is_set():
            busy = False
            try:
                reaped = await self.reap_expired_leases()
                reconciled = await self.reconcile_unknown()
                busy = reaped > 0 or reconciled >= self._cfg.batch_size
                failures = 0
            except Exception:
                failures += 1
                log.exception("outbox reconciliation cycle failed", extra={"failures": failures})
            if busy and not failures:
                continue
            await self._wait(stop, self._backoff(failures), set())

    # ------------------------------------------------------------------ claiming

    async def claim(self, limit: int | None = None, *, urgent_only: bool = False) -> list[Claimed]:
        now = self._clock.now()
        lease_until = now + timedelta(seconds=self._cfg.lease_s)
        async with self._db.transaction() as conn:
            rows = await conn.fetch(
                """
                UPDATE outbox o
                   SET status = 'in_flight', lease_owner = $1, lease_expires_at = $2,
                       attempts = o.attempts + 1, updated_at = $3
                 WHERE o.id IN (
                       SELECT id FROM outbox
                        WHERE status = 'pending' AND next_attempt_at <= $3
                          AND channel = ANY($4::text[])
                          AND (urgent OR NOT $6::boolean)
                        ORDER BY urgent DESC, next_attempt_at, id
                        LIMIT $5
                        FOR UPDATE SKIP LOCKED)
                RETURNING o.*
                """,
                self._worker_id,
                lease_until,
                now,
                self._channels,
                limit or self._cfg.batch_size,
                urgent_only,
            )
        claimed: list[Claimed] = []
        for row in rows:
            c = await self._to_claimed(row)
            if c is not None:
                claimed.append(c)
        return claimed

    async def _to_claimed(self, row: Any) -> Claimed | None:
        channel = OutboxChannel(row["channel"])
        try:
            payload = PAYLOAD_TYPES[channel].model_validate(row["payload"])
            callback = None
            if channel is OutboxChannel.SMS and self._public_base_url:
                callback = status_callback_url(self._public_base_url, row["id"])
            item = OutboxItem(
                id=row["id"],
                portfolio_id=row["portfolio_id"],
                idempotency_key=row["idempotency_key"],
                channel=channel,
                recipient=row["recipient"],
                payload=payload,
                attempts=row["attempts"],
                created_at=row["created_at"],
                status_callback_url=callback,
            )
        except ValidationError as exc:
            # A payload that does not validate will never deliver; fail it visibly.
            await self._dead_invalid(
                row, f"payload invalid for {channel.value}: {exc.error_count()} error(s)"
            )
            return None
        return Claimed(
            item=item,
            attempts=row["attempts"],
            max_attempts=row["max_attempts"],
            lease_owner=row["lease_owner"],
            lease_expires_at=row["lease_expires_at"],
            last_error=row["last_error"],
            unknown_since=row["unknown_since"],
            duplicate_risk=row["duplicate_risk"],
        )

    async def _dead_invalid(self, row: Any, message: str) -> None:
        async with self._db.transaction() as conn:
            updated = await conn.fetchrow(
                """
                UPDATE outbox SET status = 'dead', last_error = $3, lease_owner = NULL,
                                  lease_expires_at = NULL, updated_at = $4, unknown_since = NULL
                 WHERE id = $1 AND lease_owner = $2 AND status IN ('in_flight', 'unknown')
                RETURNING portfolio_id
                """,
                row["id"],
                row["lease_owner"],
                message,
                self._clock.now(),
            )
            if updated is not None:
                await self._notify(
                    conn, updated["portfolio_id"], row["id"], OutboxStatus.DEAD.value
                )

    # ------------------------------------------------------------------ delivery

    async def _deliver_guarded(self, claimed: Claimed, stats: CycleStats) -> None:
        try:
            outcome = await self.deliver_claimed(claimed)
        except Exception:
            # Completion could not be recorded (e.g. database error). The lease will expire
            # and the row will be reconciled as unknown, which is safe.
            log.exception(
                "recording outbox outcome failed", extra={"outbox_id": str(claimed.item.id)}
            )
            outcome = "error"
        stats.count(outcome)

    async def deliver_claimed(self, claimed: Claimed) -> str:
        """Deliver one claimed row and record the outcome. Returns the outcome label."""
        item = claimed.item
        deliverer = self._deliverers[item.channel]
        attrs = {names.ATTR_CHANNEL: item.channel.value, names.ATTR_PROVIDER: deliverer.provider}
        with tracer().start_as_current_span(names.SPAN_OUTBOX_DELIVER, attributes=attrs) as span:
            try:
                async with asyncio.timeout(self._cfg.deliver_timeout_s):
                    receipt = await deliverer.deliver(item)
            except ProviderError as exc:
                outcome = await self._on_failure(claimed, exc)
            except TimeoutError:
                outcome = await self._on_ambiguous(
                    claimed, f"delivery exceeded {self._cfg.deliver_timeout_s:.0f}s"
                )
            except CapabilityUnavailable as exc:
                outcome = await self._on_retryable(claimed, exc.message, None)
            except Exception as exc:
                # A deliverer bug may surface after the request was sent: treat as ambiguous.
                log.exception("deliverer raised unexpectedly", extra={"outbox_id": str(item.id)})
                outcome = await self._on_ambiguous(
                    claimed, f"deliverer error: {type(exc).__name__}"
                )
            else:
                outcome = await self._on_success(claimed, receipt)
                lag_ms = (self._clock.now() - item.created_at).total_seconds() * 1000
                latency_histogram(names.M_OUTBOX_LAG).record(max(0.0, lag_ms), attrs)
            span.set_attribute(names.ATTR_OUTCOME, outcome)
            if outcome in ("dead", "fenced"):
                span.set_status(trace.Status(trace.StatusCode.ERROR, outcome))
        return outcome

    async def _on_failure(self, claimed: Claimed, exc: ProviderError) -> str:
        if exc.ambiguous:
            return await self._on_ambiguous(claimed, exc.message)
        if exc.retryable:
            retry_after = exc.retry_after_s if isinstance(exc, RateLimited) else None
            return await self._on_retryable(claimed, exc.message, retry_after)
        return await self._finish_claim(claimed, OutboxStatus.DEAD, f"rejected: {exc.message}")

    async def _on_success(self, claimed: Claimed, receipt: DeliveryReceipt) -> str:
        now = self._clock.now()
        async with self._db.transaction() as conn:
            row = await conn.fetchrow(
                """
                UPDATE outbox
                   SET status = CASE WHEN status = 'in_flight' THEN $4 ELSE status END,
                       unknown_since = CASE WHEN status = 'in_flight' THEN NULL
                                            ELSE unknown_since END,
                       provider = $5,
                       provider_message_id = COALESCE(provider_message_id, $6),
                       sent_at = COALESCE(sent_at, $7),
                       last_error = NULL,
                       lease_owner = NULL, lease_expires_at = NULL, updated_at = $7
                 WHERE id = $1 AND lease_owner = $2 AND attempts = $3
                RETURNING status, portfolio_id
                """,
                claimed.item.id,
                claimed.lease_owner,
                claimed.attempts,
                receipt.status.value,
                receipt.provider,
                receipt.provider_message_id,
                now,
            )
            if row is None:
                # Fenced: our lease expired and the row was reaped. A receipt still proves
                # acceptance, so it resolves the row if it is awaiting reconciliation.
                row = await self._apply_receipt_to_unknown(conn, claimed.item.id, receipt, now)
                if row is None:
                    log.warning(
                        "stale outbox completion ignored",
                        extra={"outbox_id": str(claimed.item.id), "attempts": claimed.attempts},
                    )
                    return "fenced"
            if row["status"] in (OutboxStatus.FAILED.value, OutboxStatus.DEAD.value):
                await self._notify(conn, row["portfolio_id"], claimed.item.id, row["status"])
        counter(names.M_OUTBOX_DELIVERED).add(1, {names.ATTR_CHANNEL: claimed.item.channel.value})
        return "sent"

    async def _apply_receipt_to_unknown(
        self, conn: Connection, outbox_id: uuid.UUID, receipt: DeliveryReceipt, now: datetime
    ) -> Any:
        return await conn.fetchrow(
            """
            UPDATE outbox
               SET status = $2, provider = $3, provider_message_id = $4,
                   sent_at = COALESCE(sent_at, $5), lease_owner = NULL,
                   lease_expires_at = NULL, updated_at = $5, unknown_since = NULL,
                   last_error = 'resolved by a late receipt: ' || COALESCE(last_error, '')
             WHERE id = $1 AND status = 'unknown'
            RETURNING status, portfolio_id
            """,
            outbox_id,
            receipt.status.value,
            receipt.provider,
            receipt.provider_message_id,
            now,
        )

    async def _on_retryable(
        self, claimed: Claimed, message: str, retry_after_s: float | None
    ) -> str:
        delay = backoff_delay(
            claimed.attempts,
            base_s=self._cfg.backoff_base_s,
            cap_s=self._cfg.backoff_cap_s,
            rng=self._rng,
        )
        if retry_after_s is not None:
            delay = max(delay, retry_after_s)
        next_at = self._clock.now() + timedelta(seconds=delay)
        status = await self._finish_claim(
            claimed, OutboxStatus.PENDING, f"attempt {claimed.attempts}: {message}", next_at=next_at
        )
        return status

    async def _on_ambiguous(self, claimed: Claimed, message: str) -> str:
        counter(names.M_OUTBOX_AMBIGUOUS).add(1, {names.ATTR_CHANNEL: claimed.item.channel.value})
        deliverer = self._deliverers[claimed.item.channel]
        delay = 0.0 if deliverer.idempotent_retries else self._cfg.reconcile_delay_s
        next_at = self._clock.now() + timedelta(seconds=delay)
        return await self._finish_claim(
            claimed,
            OutboxStatus.UNKNOWN,
            f"attempt {claimed.attempts} outcome unknown: {message}",
            next_at=next_at,
        )

    async def _finish_claim(
        self,
        claimed: Claimed,
        status: OutboxStatus,
        message: str,
        *,
        next_at: datetime | None = None,
    ) -> str:
        return await self._finish(
            claimed.item.id, claimed.lease_owner, claimed.attempts, status, message, next_at=next_at
        )

    async def _finish(
        self,
        outbox_id: uuid.UUID,
        lease_owner: str,
        attempts: int,
        status: OutboxStatus,
        message: str,
        *,
        next_at: datetime | None = None,
    ) -> str:
        """Fenced transition out of ``in_flight``. A pending retry beyond ``max_attempts``
        becomes ``dead``. Rows already advanced by a status callback keep their status."""
        now = self._clock.now()
        async with self._db.transaction() as conn:
            # Right-hand sides see the row's previous values.
            row = await conn.fetchrow(
                """
                UPDATE outbox
                   SET status = CASE
                           WHEN status <> 'in_flight' THEN status
                           WHEN $4 = 'pending' AND attempts >= max_attempts THEN 'dead'
                           ELSE $4 END,
                       unknown_since = CASE
                           WHEN status <> 'in_flight' THEN unknown_since
                           WHEN $4 = 'unknown' THEN $7
                           ELSE NULL END,
                       next_attempt_at = COALESCE($5, next_attempt_at),
                       last_error = $6,
                       lease_owner = NULL, lease_expires_at = NULL, updated_at = $7
                 WHERE id = $1 AND lease_owner = $2 AND attempts = $3
                RETURNING status, portfolio_id
                """,
                outbox_id,
                lease_owner,
                attempts,
                status.value,
                next_at,
                _truncate(message),
                now,
            )
            if row is None:
                log.warning(
                    "stale outbox completion ignored",
                    extra={"outbox_id": str(outbox_id), "attempts": attempts},
                )
                return "fenced"
            final = row["status"]
            if final in (OutboxStatus.DEAD.value, OutboxStatus.FAILED.value):
                await self._notify(conn, row["portfolio_id"], outbox_id, final)
        if final in (OutboxStatus.DEAD.value, OutboxStatus.FAILED.value):
            counter(names.M_OUTBOX_FAILED).add(1, {names.ATTR_OUTCOME: final})
        return "retry" if final == OutboxStatus.PENDING.value else final

    async def _notify(
        self, conn: Connection, portfolio_id: uuid.UUID, outbox_id: uuid.UUID, status: str
    ) -> None:
        await notify_change(
            conn,
            Change(ChangeKind.OUTBOX, portfolio_id, str(outbox_id), {"status": status}),
        )

    # ------------------------------------------------------------------ crash recovery

    async def reap_expired_leases(self, limit: int = 100) -> int:
        """Move ``in_flight`` rows whose lease expired to ``unknown``: the holder may have
        crashed after the provider accepted the message, so a plain retry could duplicate."""
        now = self._clock.now()
        delay = timedelta(seconds=self._cfg.reconcile_delay_s)
        async with self._db.transaction() as conn:
            rows = await conn.fetch(
                f"""
                UPDATE outbox o
                   SET status = 'unknown', unknown_since = $1,
                       next_attempt_at = CASE WHEN o.channel = ANY($3::text[]) THEN $1
                                              ELSE $1 + $2::interval END,
                       last_error = {_REAPED_ERROR},
                       lease_owner = NULL, lease_expires_at = NULL, updated_at = $1
                 WHERE o.id IN (
                       SELECT id FROM outbox
                        WHERE status = 'in_flight' AND lease_expires_at < $1
                        ORDER BY lease_expires_at
                        LIMIT $4
                        FOR UPDATE SKIP LOCKED)
                RETURNING o.id, o.channel
                """,  # noqa: S608 - only module-level SQL fragments are interpolated
                now,
                delay,
                self._idempotent_channels,
                limit,
            )
        for row in rows:
            counter(names.M_OUTBOX_AMBIGUOUS).add(1, {names.ATTR_CHANNEL: row["channel"]})
            log.warning(
                "outbox lease expired; row marked unknown", extra={"outbox_id": str(row["id"])}
            )
        return len(rows)

    # ------------------------------------------------------------------ reconciliation

    async def reconcile_unknown(
        self, stats: CycleStats | None = None, limit: int | None = None
    ) -> int:
        now = self._clock.now()
        lease_until = now + timedelta(seconds=self._cfg.lease_s)
        async with self._db.transaction() as conn:
            rows = await conn.fetch(
                """
                UPDATE outbox o
                   SET lease_owner = $1, lease_expires_at = $2
                 WHERE o.id IN (
                       SELECT id FROM outbox
                        WHERE status = 'unknown' AND next_attempt_at <= $3
                          AND channel = ANY($4::text[])
                          AND (lease_owner IS NULL OR lease_expires_at < $3)
                        ORDER BY urgent DESC, next_attempt_at, id
                        LIMIT $5
                        FOR UPDATE SKIP LOCKED)
                RETURNING o.*
                """,
                self._worker_id,
                lease_until,
                now,
                self._channels,
                limit or self._cfg.batch_size,
            )
        if not rows:
            return 0
        # Lookups run in parallel (each bounded by reconcile_timeout_s), so a degraded
        # provider costs one timeout per batch rather than one per row.
        gate = asyncio.Semaphore(self._cfg.reconcile_concurrency)
        done = 0

        async def reconcile(row: Any) -> None:
            nonlocal done
            async with gate:
                try:
                    claimed = await self._to_claimed(row)
                    if claimed is None:
                        return
                    outcome = await self._reconcile_one(claimed)
                except Exception:
                    # The row keeps its lease until expiry and is reconciled again then.
                    log.exception("reconciliation failed", extra={"outbox_id": str(row["id"])})
                    outcome = "error"
                if stats is not None:
                    stats.count(f"reconcile:{outcome}")
                done += 1

        async with asyncio.TaskGroup() as tg:
            for row in rows:
                tg.create_task(reconcile(row))
        return done

    async def _reconcile_one(self, c: Claimed) -> str:
        deliverer = self._deliverers[c.item.channel]
        now = self._clock.now()
        since = c.unknown_since or now
        unknown_for = (now - since).total_seconds()
        window_over = unknown_for >= self._cfg.reconcile_window_s

        if deliverer.idempotent_retries:
            return await self._reconcile_requeue(c, "provider deduplicates resends; retrying")

        try:
            async with asyncio.timeout(self._cfg.reconcile_timeout_s):
                receipt = await deliverer.find_previous_delivery(c.item)
        except CapabilityUnavailable as exc:
            if not window_over:
                return await self._reconcile_later(c, f"awaiting status callback ({exc.reason})")
            if self._cfg.unverifiable == "retry_once" and not c.duplicate_risk:
                return await self._reconcile_requeue(
                    c,
                    f"provider cannot confirm whether attempt {c.attempts} "
                    f"was accepted ({exc.reason}); resending once",
                    duplicate_risk=True,
                )
            return await self._reconcile_dead(
                c, f"cannot confirm whether attempt {c.attempts} was accepted: {exc.reason}"
            )
        except (ProviderError, TimeoutError) as exc:
            detail = exc.message if isinstance(exc, ProviderError) else "reconciliation timed out"
            if not window_over:
                return await self._reconcile_later(c, f"reconciliation failed: {detail}")
            return await self._reconcile_dead(
                c,
                f"provider unreachable for reconciliation for {unknown_for:.0f}s: {detail}",
            )

        if receipt is not None:
            if await self._receipt_claimed_elsewhere(c.item.id, receipt):
                # Same recipient and body as another row's message: not evidence for this row.
                receipt = None
                if window_over:
                    return await self._reconcile_dead(
                        c,
                        "only matching provider message belongs to another outbox row; "
                        "cannot confirm this row",
                    )
                return await self._reconcile_later(
                    c, "matching provider message belongs to another row"
                )
            return await self._reconcile_found(c, receipt)
        if not window_over:
            return await self._reconcile_later(c, "provider has no record yet")
        return await self._reconcile_requeue(
            c, f"provider has no record of attempt {c.attempts} after {unknown_for:.0f}s; retrying"
        )

    async def _receipt_claimed_elsewhere(
        self, outbox_id: uuid.UUID, receipt: DeliveryReceipt
    ) -> bool:
        async with self._db.acquire() as conn:
            other = await conn.fetchval(
                "SELECT 1 FROM outbox WHERE provider = $1 AND provider_message_id = $2"
                " AND id <> $3",
                receipt.provider,
                receipt.provider_message_id,
                outbox_id,
            )
        return other is not None

    async def _reconcile_update(
        self, c: Claimed, assignments: str, params: Sequence[object]
    ) -> Any:
        async with self._db.transaction() as conn:
            row = await conn.fetchrow(
                f"""
                UPDATE outbox SET {assignments}, lease_owner = NULL, lease_expires_at = NULL
                 WHERE id = $1 AND status = 'unknown' AND lease_owner = $2
                   AND lease_expires_at = $3
                RETURNING status, portfolio_id
                """,  # noqa: S608 - only module-level SQL fragments are interpolated
                c.item.id,
                c.lease_owner,
                c.lease_expires_at,
                *params,
            )
            if row is not None and row["status"] in (
                OutboxStatus.DEAD.value,
                OutboxStatus.FAILED.value,
            ):
                await self._notify(conn, row["portfolio_id"], c.item.id, row["status"])
        return row

    async def _reconcile_found(self, c: Claimed, receipt: DeliveryReceipt) -> str:
        now = self._clock.now()
        row = await self._reconcile_update(
            c,
            "status = $4, provider = $5, provider_message_id = $6, sent_at = COALESCE(sent_at, $7),"
            " updated_at = $7, unknown_since = NULL,"
            " last_error = 'reconciled: provider accepted attempt ' || attempts",
            [receipt.status.value, receipt.provider, receipt.provider_message_id, now],
        )
        return "found" if row is not None else "fenced"

    async def _reconcile_later(self, c: Claimed, message: str) -> str:
        next_at = self._clock.now() + timedelta(seconds=self._cfg.reconcile_interval_s)
        row = await self._reconcile_update(
            c, "next_attempt_at = $4, last_error = $5", [next_at, _truncate(message)]
        )
        return "later" if row is not None else "fenced"

    async def _reconcile_requeue(
        self, c: Claimed, message: str, *, duplicate_risk: bool = False
    ) -> str:
        now = self._clock.now()
        row = await self._reconcile_update(
            c,
            "status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'pending' END,"
            " next_attempt_at = $4, updated_at = $4, last_error = $5, unknown_since = NULL,"
            " duplicate_risk = duplicate_risk OR $6",
            [now, _truncate(message), duplicate_risk],
        )
        if row is None:
            return "fenced"
        if row["status"] == OutboxStatus.DEAD.value:
            counter(names.M_OUTBOX_FAILED).add(1, {names.ATTR_OUTCOME: "dead"})
            return "dead"
        return "requeued"

    async def _reconcile_dead(self, c: Claimed, message: str) -> str:
        now = self._clock.now()
        row = await self._reconcile_update(
            c,
            "status = 'dead', updated_at = $4, last_error = $5, unknown_since = NULL",
            [now, _truncate(message)],
        )
        if row is None:
            return "fenced"
        counter(names.M_OUTBOX_FAILED).add(1, {names.ATTR_OUTCOME: "dead"})
        return "dead"
