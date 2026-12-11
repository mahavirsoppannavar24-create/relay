"""Business-hours arithmetic: properties over random instants (including both DST
transitions in America/Chicago and Europe/London) plus pinned examples."""

from __future__ import annotations

import itertools
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from relay.policy.calendar import (
    add_business_time,
    business_intervals,
    in_quiet_hours,
    is_business_time,
    next_business_open,
    offer_windows,
    quiet_hours_end,
)
from relay.policy.model import BusinessHours

ZONES = ["America/Chicago", "Europe/London"]
# DST transitions in 2026: Chicago 03-08 / 11-01, London 03-29 / 10-25.
TRANSITION_DAYS = [date(2026, 3, 8), date(2026, 11, 1), date(2026, 3, 29), date(2026, 10, 25)]

WEEKLY_SHAPES = [
    {"mon": ["08:00-18:00"], "tue": ["08:00-18:00"], "wed": ["08:00-18:00"],
     "thu": ["08:00-18:00"], "fri": ["08:00-17:00"], "sat": ["09:00-13:00"]},
    # Split days and overnight-adjacent ranges that straddle the 01:00-03:00 DST hours.
    {d: ["00:00-02:30", "07:00-12:00", "13:00-24:00"] for d in ("mon", "wed", "fri", "sun")},
    {"sat": ["01:00-03:00"], "sun": ["01:00-03:00", "22:00-24:00"]},
]  # fmt: skip


def hours_for(zone: str, shape: int, holidays: list[date]) -> BusinessHours:
    return BusinessHours.model_validate(
        {"timezone": zone, "weekly": WEEKLY_SHAPES[shape], "holidays": holidays}
    )


def business_between(a: datetime, b: datetime, hours: BusinessHours) -> timedelta:
    total = timedelta(0)
    for start, end in business_intervals(a, hours):
        if start >= b:
            break
        total += min(end, b) - max(start, a)
    return total


instants = st.one_of(
    st.datetimes(
        min_value=datetime(2026, 1, 1), max_value=datetime(2026, 12, 20), timezones=st.just(UTC)
    ),
    # Concentrate a share of examples within a day of a DST transition.
    st.builds(
        lambda d, minutes: (
            datetime(d.year, d.month, d.day, tzinfo=UTC) + timedelta(minutes=minutes)
        ),
        st.sampled_from(TRANSITION_DAYS),
        st.integers(min_value=-24 * 60, max_value=48 * 60),
    ),
)
holiday_lists = st.lists(st.sampled_from([*TRANSITION_DAYS, date(2026, 12, 25)]), max_size=3)
durations = st.integers(min_value=0, max_value=40 * 3600).map(lambda s: timedelta(seconds=s))


@settings(max_examples=300, deadline=None)
@given(
    start=instants,
    duration=durations,
    zone=st.sampled_from(ZONES),
    shape=st.integers(0, len(WEEKLY_SHAPES) - 1),
    holidays=holiday_lists,
)
def test_add_business_time_consumes_exactly_the_budget(
    start: datetime, duration: timedelta, zone: str, shape: int, holidays: list[date]
) -> None:
    hours = hours_for(zone, shape, holidays)
    end = add_business_time(start, duration, hours)
    assert end >= start
    assert business_between(start, end, hours) == duration
    # The deadline is inside business hours or exactly at a closing instant.
    assert is_business_time(end, hours) or is_business_time(end - timedelta(microseconds=1), hours)
    if duration > timedelta(0):
        assert end.astimezone(ZoneInfo(zone)).date() not in holidays or is_business_time(
            end - timedelta(microseconds=1), hours
        )


@settings(max_examples=200, deadline=None)
@given(
    start=instants,
    a=durations,
    b=durations,
    zone=st.sampled_from(ZONES),
    shape=st.integers(0, len(WEEKLY_SHAPES) - 1),
)
def test_add_business_time_is_monotonic(
    start: datetime, a: timedelta, b: timedelta, zone: str, shape: int
) -> None:
    hours = hours_for(zone, shape, [])
    lo, hi = sorted((a, b))
    assert add_business_time(start, lo, hours) <= add_business_time(start, hi, hours)
    later = start + timedelta(hours=3)
    assert add_business_time(start, lo, hours) <= add_business_time(later, lo, hours)


@settings(max_examples=200, deadline=None)
@given(at=instants, zone=st.sampled_from(ZONES), shape=st.integers(0, len(WEEKLY_SHAPES) - 1),
       holidays=holiday_lists)  # fmt: skip
def test_next_business_open_is_the_first_business_instant(
    at: datetime, zone: str, shape: int, holidays: list[date]
) -> None:
    hours = hours_for(zone, shape, holidays)
    opened = next_business_open(at, hours)
    assert opened >= at
    assert is_business_time(opened, hours)
    assert business_between(at, opened, hours) == timedelta(0)
    assert opened.astimezone(ZoneInfo(zone)).date() not in holidays


@settings(max_examples=200, deadline=None)
@given(
    after=instants,
    count=st.integers(1, 5),
    length_h=st.integers(1, 4),
    zone=st.sampled_from(ZONES),
    holidays=holiday_lists,
)
def test_offer_windows_lie_inside_single_business_intervals(
    after: datetime, count: int, length_h: int, zone: str, holidays: list[date]
) -> None:
    hours = hours_for(zone, 0, holidays)
    length = timedelta(hours=length_h)
    windows = offer_windows(after, count, length, hours)
    assert len(windows) == count
    for (_s1, e1), (s2, _e2) in itertools.pairwise(windows):
        assert e1 <= s2
    for start, end in windows:
        assert start >= after
        assert end - start == length
        assert business_between(start, end, hours) == length  # no closed time inside
        assert start.astimezone(ZoneInfo(zone)).date() not in holidays


CHI = ZoneInfo("America/Chicago")
LON = ZoneInfo("Europe/London")


def local(zone: ZoneInfo, y: int, mo: int, d: int, h: int, mi: int) -> datetime:
    return datetime(y, mo, d, h, mi, tzinfo=zone).astimezone(UTC)


def test_spring_forward_range_has_its_real_length() -> None:
    hours = hours_for("America/Chicago", 2, [])
    # Sunday 2026-03-08 01:00-03:00 local spans the jump: one real hour.
    start = local(CHI, 2026, 3, 8, 1, 0)
    assert add_business_time(start, timedelta(hours=1), hours) == local(CHI, 2026, 3, 8, 3, 0)
    assert add_business_time(start, timedelta(hours=1, minutes=1), hours) == local(
        CHI, 2026, 3, 8, 22, 1
    )


def test_fall_back_day_business_hours_are_wall_clock() -> None:
    hours = hours_for("Europe/London", 0, [])
    # Saturday 2026-10-24 12:00 BST, 2h budget: 1h Saturday, then Monday 08:00 GMT + 1h.
    end = add_business_time(local(LON, 2026, 10, 24, 12, 0), timedelta(hours=2), hours)
    assert end == local(LON, 2026, 10, 26, 9, 0)
    assert end.astimezone(LON).utcoffset() == timedelta(0)


def test_holidays_are_skipped() -> None:
    hours = hours_for("America/Chicago", 0, [date(2026, 12, 25)])
    # Thursday 2026-12-24 17:00 + 2h: Thursday closes 18:00, Friday is a holiday.
    end = add_business_time(local(CHI, 2026, 12, 24, 17, 0), timedelta(hours=2), hours)
    assert end == local(CHI, 2026, 12, 26, 10, 0)
    assert next_business_open(local(CHI, 2026, 12, 25, 10, 0), hours) == local(
        CHI, 2026, 12, 26, 9, 0
    )


def test_policy_with_no_open_time_is_reported() -> None:
    hours = BusinessHours.model_validate({"timezone": "UTC", "weekly": {}})
    with pytest.raises(ValueError, match="no open time"):
        next_business_open(datetime(2026, 1, 1, tzinfo=UTC), hours)


@pytest.mark.parametrize(
    ("quiet", "at_local", "inside", "ends_local"),
    [
        ("21:00-24:00", (2026, 6, 1, 22, 30), True, (2026, 6, 2, 0, 0)),
        ("21:00-24:00", (2026, 6, 1, 20, 59), False, (2026, 6, 1, 20, 59)),
        ("21:00-07:00", (2026, 6, 1, 23, 0), True, (2026, 6, 2, 7, 0)),
        ("21:00-07:00", (2026, 6, 2, 6, 59), True, (2026, 6, 2, 7, 0)),
        ("21:00-07:00", (2026, 6, 2, 7, 0), False, (2026, 6, 2, 7, 0)),
        # Wrapping quiet period across the fall-back night ends at local 07:00 (CST).
        ("21:00-07:00", (2026, 10, 31, 23, 0), True, (2026, 11, 1, 7, 0)),
    ],
)
def test_quiet_hours(
    quiet: str,
    at_local: tuple[int, int, int, int, int],
    inside: bool,
    ends_local: tuple[int, int, int, int, int],
) -> None:
    at = local(CHI, *at_local)
    assert in_quiet_hours(at, quiet, CHI) is inside
    assert quiet_hours_end(at, quiet, CHI) == local(CHI, *ends_local)
