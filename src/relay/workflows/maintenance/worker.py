"""Temporal worker hosting the maintenance workflow and its activities."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any

from temporalio.client import Client
from temporalio.worker import Worker
from temporalio.worker.workflow_sandbox import SandboxedWorkflowRunner, SandboxRestrictions

from relay.workflows.contracts import TASK_QUEUE
from relay.workflows.maintenance.activities import MaintenanceActivities
from relay.workflows.maintenance.workflow import MaintenanceRequestWorkflow

# Pure, deterministic modules the workflow imports. Passing them through means they are
# imported once per process instead of once per workflow run inside the sandbox (pydantic
# model construction is expensive); none of them hold mutable module state.
SANDBOX_PASSTHROUGH = (
    "pydantic",
    "pydantic_core",
    "annotated_types",
    "relay.domain",
    "relay.policy",
    "relay.workflows.contracts",
    "relay.workflows.maintenance.models",
    "relay.workflows.maintenance.state",
    "relay.workflows.maintenance.templates",
)


def workflow_runner() -> SandboxedWorkflowRunner:
    return SandboxedWorkflowRunner(
        restrictions=SandboxRestrictions.default.with_passthrough_modules(*SANDBOX_PASSTHROUGH)
    )


def build_worker(
    client: Client,
    activities: MaintenanceActivities | Sequence[Callable[..., Any]],
    *,
    task_queue: str = TASK_QUEUE,
    max_concurrent_activities: int = 50,
) -> Worker:
    """``activities`` is normally a ``MaintenanceActivities``; tests pass functions
    registered under the same activity names."""
    acts = activities.all() if isinstance(activities, MaintenanceActivities) else list(activities)
    return Worker(
        client,
        task_queue=task_queue,
        workflows=[MaintenanceRequestWorkflow],
        activities=acts,
        workflow_runner=workflow_runner(),
        max_concurrent_activities=max_concurrent_activities,
    )
