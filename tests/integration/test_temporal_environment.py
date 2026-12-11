"""Proves the Temporal features the maintenance workflow relies on work in the time-skipping
test environment: durable timers that skip, signals, Updates with validators and update
ids for idempotency, and queries."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import timedelta

import pytest
from temporalio import workflow
from temporalio.client import WorkflowUpdateFailedError
from temporalio.worker import Worker

from tests.testkit.temporal import time_skipping_env

pytestmark = pytest.mark.temporal


@dataclass
class Approval:
    approved: bool
    amount_cents: int


@workflow.defn(name="RelayEnvironmentProbe")
class ProbeWorkflow:
    def __init__(self) -> None:
        self._approval: Approval | None = None
        self._messages: list[str] = []
        self._updates_applied = 0

    @workflow.run
    async def run(self, timeout_s: int) -> str:
        try:
            await workflow.wait_condition(
                lambda: self._approval is not None, timeout=timedelta(seconds=timeout_s)
            )
        except TimeoutError:
            return f"timed out with {len(self._messages)} messages"
        assert self._approval is not None
        return f"approved={self._approval.approved} updates={self._updates_applied}"

    @workflow.signal
    def tenant_message(self, text: str) -> None:
        self._messages.append(text)

    @workflow.update
    def decide(self, decision: Approval) -> str:
        self._updates_applied += 1
        self._approval = decision
        return "accepted"

    @decide.validator
    def _validate_decide(self, decision: Approval) -> None:
        if decision.amount_cents < 0:
            raise ValueError("amount must be non-negative")
        if self._approval is not None:
            raise ValueError("already decided")

    @workflow.query
    def message_count(self) -> int:
        return len(self._messages)


async def test_timers_skip_and_signals_queries_work() -> None:
    async with (
        time_skipping_env() as env,
        Worker(env.client, task_queue="probe", workflows=[ProbeWorkflow]),
    ):
        handle = await env.client.start_workflow(
            ProbeWorkflow.run, 3 * 24 * 3600, id=f"probe-{uuid.uuid4()}", task_queue="probe"
        )
        await handle.signal(ProbeWorkflow.tenant_message, "hello")
        assert await handle.query(ProbeWorkflow.message_count) == 1
        assert await handle.result() == "timed out with 1 messages"


async def test_updates_with_validators_and_ids() -> None:
    async with (
        time_skipping_env() as env,
        Worker(env.client, task_queue="probe", workflows=[ProbeWorkflow]),
    ):
        handle = await env.client.start_workflow(
            ProbeWorkflow.run, 3600, id=f"probe-{uuid.uuid4()}", task_queue="probe"
        )
        with pytest.raises(WorkflowUpdateFailedError):
            await handle.execute_update(ProbeWorkflow.decide, Approval(True, -1), id="cmd-0")
        result = await handle.execute_update(ProbeWorkflow.decide, Approval(True, 500), id="cmd-1")
        assert result == "accepted"
        # Re-sending the same command id must not apply it twice.
        again = await handle.execute_update(ProbeWorkflow.decide, Approval(True, 500), id="cmd-1")
        assert again == "accepted"
        assert await handle.result() == "approved=True updates=1"
