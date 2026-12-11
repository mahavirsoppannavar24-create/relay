from __future__ import annotations

import asyncio
import time

import pytest

from tests.testkit.virtual_time import LeakedTasks, VirtualLoopDeadlock, now, run_virtual


def test_sleep_advances_virtual_time_without_wall_time() -> None:
    async def main() -> float:
        await asyncio.sleep(3600)
        return now()

    started = time.monotonic()
    assert run_virtual(main) == pytest.approx(3600.0)
    assert time.monotonic() - started < 1.0


def test_timers_fire_in_deadline_order_with_exact_times() -> None:
    fired: list[tuple[str, float]] = []

    async def sleeper(name: str, delay: float) -> None:
        await asyncio.sleep(delay)
        fired.append((name, now()))

    async def main() -> None:
        async with asyncio.TaskGroup() as tg:
            tg.create_task(sleeper("c", 0.3))
            tg.create_task(sleeper("a", 0.1))
            tg.create_task(sleeper("b", 0.2))

    run_virtual(main)
    assert [n for n, _ in fired] == ["a", "b", "c"]
    assert [t for _, t in fired] == pytest.approx([0.1, 0.2, 0.3])


def test_timeouts_are_exact() -> None:
    async def main() -> float:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(1.5):
                await asyncio.Event().wait()
        return now()

    assert run_virtual(main) == pytest.approx(1.5)


def test_deadlock_is_reported_instead_of_hanging() -> None:
    async def main() -> None:
        await asyncio.Event().wait()

    with pytest.raises(VirtualLoopDeadlock, match="no pending timers"):
        run_virtual(main)


def test_leaked_tasks_fail_the_test() -> None:
    async def main() -> None:
        asyncio.get_running_loop().create_task(asyncio.sleep(10), name="leaky")

    with pytest.raises(LeakedTasks, match="leaky"):
        run_virtual(main)


def test_runs_are_deterministic() -> None:
    async def main() -> list[str]:
        order: list[str] = []

        async def worker(name: str, delays: list[float]) -> None:
            for d in delays:
                await asyncio.sleep(d)
                order.append(f"{name}@{now():.3f}")

        async with asyncio.TaskGroup() as tg:
            tg.create_task(worker("x", [0.02, 0.02, 0.05]))
            tg.create_task(worker("y", [0.04, 0.01, 0.01]))
            tg.create_task(worker("z", [0.0, 0.04, 0.02]))
        return order

    assert run_virtual(main) == run_virtual(main)
