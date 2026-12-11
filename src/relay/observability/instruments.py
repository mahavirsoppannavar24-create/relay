"""Shared OpenTelemetry instruments.

Only the OpenTelemetry *API* is used here; when the host process has not configured an SDK
(tests, CLI tools) every instrument is a no-op. SDK/exporter setup is the host's job.
Instruments are created lazily so that SDK configuration done after import still applies.
"""

from __future__ import annotations

from functools import cache

from opentelemetry import metrics, trace
from opentelemetry.metrics import Counter, Histogram, UpDownCounter, _Gauge

from relay.observability import names


def tracer() -> trace.Tracer:
    return trace.get_tracer(names.TRACER_NAME)


def _meter() -> metrics.Meter:
    return metrics.get_meter(names.METER_NAME)


@cache
def latency_histogram(name: str) -> Histogram:
    return _meter().create_histogram(name, unit="ms")


@cache
def counter(name: str) -> Counter:
    return _meter().create_counter(name)


@cache
def up_down_counter(name: str) -> UpDownCounter:
    return _meter().create_up_down_counter(name)


@cache
def gauge(name: str) -> _Gauge:
    """Synchronous gauge (last value wins), for levels sampled by a periodic loop."""
    return _meter().create_gauge(name)
