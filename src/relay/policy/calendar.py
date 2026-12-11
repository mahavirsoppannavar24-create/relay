"""Business-hours arithmetic in a property's local time zone.

Pure functions over ``BusinessHours`` (policy) and timezone-aware datetimes. Every result is
timezone-aware UTC so it can be compared with ``temporalio.workflow.now()`` directly; local
time exists only while intervals are being computed.

DST handling: business hours are written in local wall-clock time. Each day's ranges are
converted to absolute instants with ``zoneinfo`` (``fold=0``), so a range spanning a
transition has its real elapsed length (an 08:00-18:00 day is 10 hours on both transition
days, but a 01:00-03:00 range on the spring-forward night is one hour). A local time that does
not exist (inside the spring-forward gap) resolves to the instant the clock would show if it
had not jumped, i.e. one hour later in the new offset -- the same instant a human reading a
wall clock would observe.

Holidays are property-local dates on which no range is open.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from relay.policy.model import BusinessHours, TimeRange, Weekday

# Upper bound on how far ahead interval searches look. A policy that is open at least once
# in this horizon is usable; one that is not (every weekday empty, or all days holidays) is
# a configuration error surfaced as ValueError rather than an endless loop.
SEARCH_HORIZON_DAYS = 3 * 366

_WEEKDAYS = list(Weekday)


def _require_aware(at: datetime, name: str = "at") -> None:
    if at.tzinfo is None or at.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")


def _local_instant(day: date, clock: time, tz: ZoneInfo) -> datetime:
    """Absolute instant of local wall-clock ``clock`` on ``day``; ``time.max`` is midnight
    at the end of the day (ranges are written ``"18:00-24:00"``)."""
    if clock == time.max:
        return datetime.combine(day + timedelta(days=1), time(0), tzinfo=tz).astimezone(UTC)
    return datetime.combine(day, clock, tzinfo=tz).astimezone(UTC)


def _day_intervals(
    day: date, hours: BusinessHours, tz: ZoneInfo
) -> list[tuple[datetime, datetime]]:
    if day in hours.holidays:
        return []
    ranges = hours.weekly.get(_WEEKDAYS[day.weekday()], [])
    out: list[tuple[datetime, datetime]] = []
    for r in sorted(ranges, key=lambda r: r.start):
        start = _local_instant(day, r.start, tz)
        end = _local_instant(day, r.end, tz)
        if end > start:
            out.append((start, end))
    return out


def business_intervals(
    after: datetime, hours: BusinessHours
) -> Iterator[tuple[datetime, datetime]]:
    """Open intervals ``[open, close)`` in UTC, in order, whose close lies after ``after``.

    Raises ``ValueError`` when no interval opens within ``SEARCH_HORIZON_DAYS``.
    """
    _require_aware(after)
    tz = ZoneInfo(hours.timezone)
    day = after.astimezone(tz).date() - timedelta(days=1)
    empty_days = 0
    while empty_days <= SEARCH_HORIZON_DAYS:
        found = False
        for start, end in _day_intervals(day, hours, tz):
            if end > after:
                found = True
                yield start, end
        empty_days = 0 if found else empty_days + 1
        day += timedelta(days=1)
    raise ValueError(
        f"business hours ({hours.timezone}) have no open time within {SEARCH_HORIZON_DAYS} days"
    )


def is_business_time(at: datetime, hours: BusinessHours) -> bool:
    _require_aware(at)
    tz = ZoneInfo(hours.timezone)
    local_day = at.astimezone(tz).date()
    return any(
        start <= at < end
        for day in (local_day - timedelta(days=1), local_day)
        for start, end in _day_intervals(day, hours, tz)
    )


def next_business_open(at: datetime, hours: BusinessHours) -> datetime:
    """``at`` itself (in UTC) during business hours, else the next opening instant."""
    for start, _end in business_intervals(at, hours):
        return max(start, at.astimezone(UTC))
    raise AssertionError(
        "unreachable: business_intervals raises when exhausted"
    )  # pragma: no cover


def add_business_time(start: datetime, duration: timedelta, hours: BusinessHours) -> datetime:
    """The instant at which ``duration`` of business time has elapsed after ``start``.

    Time outside business hours does not count. A zero duration yields the next business
    instant (``start`` itself if it is inside business hours). The result may equal a
    closing instant: a two-hour budget started at 16:00 with an 18:00 close ends at 18:00.
    """
    if duration < timedelta(0):
        raise ValueError("duration must not be negative")
    _require_aware(start, "start")
    start_utc = start.astimezone(UTC)
    remaining = duration
    for open_at, close_at in business_intervals(start_utc, hours):
        seg_start = max(open_at, start_utc)
        available = close_at - seg_start
        if remaining <= available:
            return seg_start + remaining
        remaining -= available
    raise AssertionError(
        "unreachable: business_intervals raises when exhausted"
    )  # pragma: no cover


def offer_windows(
    after: datetime, count: int, length: timedelta, hours: BusinessHours
) -> list[tuple[datetime, datetime]]:
    """``count`` non-overlapping appointment windows of ``length``, each wholly inside one
    business interval, starting no earlier than ``after``.

    Window starts are aligned to the top of a local hour (or to the interval's opening time if
    that is later) so the windows read naturally in a text message. Raises ``ValueError``
    when ``length`` does not fit in any business interval within the search horizon.
    """
    if count < 1:
        raise ValueError("count must be positive")
    if length <= timedelta(0):
        raise ValueError("length must be positive")
    _require_aware(after)
    tz = ZoneInfo(hours.timezone)
    out: list[tuple[datetime, datetime]] = []
    for open_at, close_at in business_intervals(after, hours):
        t = max(open_at, _ceil_to_local_hour(after.astimezone(UTC), tz))
        while t + length <= close_at:
            out.append((t, t + length))
            if len(out) == count:
                return out
            t += length
    raise AssertionError(
        "unreachable: business_intervals raises when exhausted"
    )  # pragma: no cover


def wall_clock_windows(
    after: datetime, count: int, length: timedelta, tz: ZoneInfo
) -> list[tuple[datetime, datetime]]:
    """Consecutive windows ignoring business hours (emergency dispatch)."""
    if count < 1 or length <= timedelta(0):
        raise ValueError("count and length must be positive")
    _require_aware(after)
    t = _ceil_to_local_hour(after.astimezone(UTC), tz)
    return [(t + i * length, t + (i + 1) * length) for i in range(count)]


def _ceil_to_local_hour(at: datetime, tz: ZoneInfo) -> datetime:
    local = at.astimezone(tz)
    floored = local.replace(minute=0, second=0, microsecond=0)
    if floored == local:
        return at
    # Absolute arithmetic: across a DST jump this lands on the next real hour boundary.
    return floored.astimezone(UTC) + timedelta(hours=1)


# --- quiet hours --------------------------------------------------------------------------


def _parse_quiet(quiet_hours: str | TimeRange) -> tuple[time, time]:
    if isinstance(quiet_hours, TimeRange):
        return quiet_hours.start, quiet_hours.end
    text = quiet_hours.strip()
    try:
        a, b = text.split("-")
        h1, m1 = (int(x) for x in a.split(":"))
        h2, m2 = (int(x) for x in b.split(":"))
        start = time(h1, m1)
        end = time.max if (h2, m2) == (24, 0) else time(h2, m2)
    except ValueError as exc:
        raise ValueError(f"invalid quiet hours {quiet_hours!r}; expected 'HH:MM-HH:MM'") from exc
    if start == end:
        raise ValueError("quiet hours start and end must differ")
    return start, end


def in_quiet_hours(at: datetime, quiet_hours: str | TimeRange, tz: ZoneInfo) -> bool:
    """Whether ``at`` falls in the property-local quiet period. ``"21:00-07:00"`` wraps
    past midnight; ``"21:00-24:00"`` ends at midnight."""
    _require_aware(at)
    start, end = _parse_quiet(quiet_hours)
    local = at.astimezone(tz).time().replace(tzinfo=None)
    if start < end:
        return start <= local < end or (end == time.max and local >= start)
    return local >= start or local < end


def quiet_hours_end(at: datetime, quiet_hours: str | TimeRange, tz: ZoneInfo) -> datetime:
    """The instant the quiet period containing ``at`` ends (UTC); ``at`` itself (in UTC)
    when it is not in quiet hours."""
    if not in_quiet_hours(at, quiet_hours, tz):
        return at.astimezone(UTC)
    start, end = _parse_quiet(quiet_hours)
    local = at.astimezone(tz)
    day = local.date()
    if start >= end and local.time().replace(tzinfo=None) >= start:
        day += timedelta(days=1)  # wrapped range: ends tomorrow morning
    return _local_instant(day, end, tz)
