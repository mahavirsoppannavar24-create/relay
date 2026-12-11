from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest


@pytest.fixture(autouse=True)
async def no_leaked_tasks() -> AsyncIterator[None]:
    """Every task alive after a test (adapters *and* fake servers torn down) is a leak.

    Requested first by every test in this package, so it is torn down last.
    """
    before = asyncio.all_tasks()
    yield
    current = asyncio.current_task()
    for _ in range(20):
        leaked = [t for t in asyncio.all_tasks() - before if t is not current and not t.done()]
        if not leaked:
            return
        await asyncio.sleep(0.01)
    pytest.fail(f"tasks outlived the test: {[t.get_name() for t in leaked]}")
