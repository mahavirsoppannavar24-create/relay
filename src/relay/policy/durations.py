"""Compact duration syntax used in policy documents: ``90s``, ``30m``, ``2h``, ``1d``, ``1h30m``.

Integers are accepted as seconds. ISO-8601 is deliberately not accepted: operators edit these
files by hand and one unambiguous syntax is easier to review.
"""

from __future__ import annotations

import re
from datetime import timedelta

_TOKEN = re.compile(r"(\d+)([smhd])")
_FULL = re.compile(r"^(?:\d+[smhd])+$")
_UNIT_SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86400}


def parse_duration(value: object) -> timedelta:
    if isinstance(value, timedelta):
        return value
    if isinstance(value, bool):
        raise ValueError("duration must be a string like '30m' or an integer number of seconds")
    if isinstance(value, int):
        if value < 0:
            raise ValueError("duration must not be negative")
        return timedelta(seconds=value)
    if not isinstance(value, str):
        raise ValueError("duration must be a string like '30m' or an integer number of seconds")
    text = value.strip().lower().replace(" ", "")
    if not _FULL.match(text):
        raise ValueError(f"invalid duration {value!r}; expected e.g. '45s', '30m', '2h', '1d2h'")
    seen: set[str] = set()
    total = 0
    for amount, unit in _TOKEN.findall(text):
        if unit in seen:
            raise ValueError(f"duration {value!r} repeats unit {unit!r}")
        seen.add(unit)
        total += int(amount) * _UNIT_SECONDS[unit]
    return timedelta(seconds=total)


def format_duration(value: timedelta) -> str:
    seconds = int(value.total_seconds())
    if seconds == 0:
        return "0s"
    parts = []
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60), ("s", 1)):
        amount, seconds = divmod(seconds, size)
        if amount:
            parts.append(f"{amount}{unit}")
    return "".join(parts)
