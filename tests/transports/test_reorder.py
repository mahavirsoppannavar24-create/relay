"""ReorderBuffer invariants (property-based)."""

from __future__ import annotations

import itertools

from hypothesis import given, settings
from hypothesis import strategies as st

from relay.realtime.transports.reorder import ReorderBuffer


def _bounded_shuffle(n: int, max_shift: int, keys: list[float]) -> list[int]:
    """1..n permuted so that no element arrives more than ``max_shift`` places early or
    late: sort by position plus a jitter in [0, max_shift]."""
    return [seq for _, seq in sorted((i + keys[i] * max_shift, i + 1) for i in range(n))]


@settings(max_examples=300, deadline=None)
@given(
    n=st.integers(min_value=1, max_value=60),
    window=st.integers(min_value=1, max_value=6),
    data=st.data(),
)
def test_bounded_displacement_is_fully_reordered(n: int, window: int, data: st.DataObject) -> None:
    keys = data.draw(st.lists(st.floats(0, 1), min_size=n, max_size=n))
    arrivals = _bounded_shuffle(n, window, keys)
    buffer: ReorderBuffer[int] = ReorderBuffer(window=window, max_delay_s=1.0, after=0)
    released: list[int] = []
    for seq in arrivals:
        assert not buffer.is_late(seq)
        released += buffer.offer(seq, seq, now=0.0)  # no time passes: only the window acts
    released += buffer.drain()
    assert released == list(range(1, n + 1))


@settings(max_examples=300, deadline=None)
@given(
    arrivals=st.lists(st.tuples(st.integers(1, 40), st.floats(0, 0.5)), min_size=1, max_size=80),
    window=st.integers(0, 6),
    delay=st.floats(0, 0.2),
)
def test_any_arrival_order_never_loses_or_reorders(
    arrivals: list[tuple[int, float]], window: int, delay: float
) -> None:
    """Arbitrary order, duplicates and skipped numbers: every frame is either released once
    or reported late; released sequence numbers never decrease; nothing stays held longer
    than the window/time bound allows."""
    buffer: ReorderBuffer[tuple[int, int]] = ReorderBuffer(window=window, max_delay_s=delay)
    released: list[tuple[int, int]] = []
    late: list[tuple[int, int]] = []
    now = 0.0
    for index, (seq, step) in enumerate(arrivals):
        now += step
        released += buffer.expire(now)
        item = (seq, index)
        if buffer.is_late(seq):
            late.append(item)
        else:
            released += buffer.offer(seq, item, now)
        assert buffer.held <= window
        deadline = buffer.next_deadline()
        assert deadline is None or deadline > now
    released += buffer.drain()
    assert sorted(released + late, key=lambda i: i[1]) == [
        (s, i) for i, (s, _) in enumerate(arrivals)
    ]
    seqs = [s for s, _ in released]
    assert seqs == sorted(seqs)
    # Equal numbers keep their arrival order.
    for a, b in itertools.pairwise(released):
        if a[0] == b[0]:
            assert a[1] < b[1]


def test_in_order_frames_are_released_without_delay() -> None:
    buffer: ReorderBuffer[int] = ReorderBuffer(window=5, max_delay_s=0.06, after=1)
    for seq in range(2, 10):
        assert buffer.offer(seq, seq, now=0.0) == [seq]
    assert buffer.held == 0


def test_gap_is_held_until_deadline() -> None:
    buffer: ReorderBuffer[int] = ReorderBuffer(window=5, max_delay_s=0.06, after=1)
    assert buffer.offer(3, 3, now=0.0) == []
    assert buffer.offer(4, 4, now=0.01) == []
    assert buffer.next_deadline() == 0.06
    assert buffer.expire(0.059) == []
    assert buffer.expire(0.06) == [3, 4]
    assert buffer.is_late(2)
    assert not buffer.is_late(4)  # a shared number is not late
