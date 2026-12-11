"""Temporal test environments.

``time_skipping_env`` starts Temporal's time-skipping test server through the SDK. On first
use the SDK fetches the test-server binary matching the pinned SDK version from Temporal's
release distribution and caches it; set ``RELAY_TEMPORAL_TEST_SERVER`` to the path of an
existing binary to skip that. Set ``RELAY_TEST_TEMPORAL_ADDRESS`` to run against an already
running dev server instead (``temporal server start-dev``) -- time then is real.
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from temporalio.client import Client
from temporalio.testing import WorkflowEnvironment


@asynccontextmanager
async def time_skipping_env() -> AsyncIterator[WorkflowEnvironment]:
    existing = os.environ.get("RELAY_TEMPORAL_TEST_SERVER")
    env = await WorkflowEnvironment.start_time_skipping(test_server_existing_path=existing)
    try:
        yield env
    finally:
        await env.shutdown()


@asynccontextmanager
async def external_dev_server_client() -> AsyncIterator[Client | None]:
    address = os.environ.get("RELAY_TEST_TEMPORAL_ADDRESS")
    if not address:
        yield None
        return
    yield await Client.connect(address)
