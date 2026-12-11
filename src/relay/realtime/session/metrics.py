"""Metric recording seam for the voice engine.

The engine records through ``VoiceMetrics`` so that hosts use OpenTelemetry (the default,
via ``relay.observability.instruments``) while tests can assert on recorded values without
installing a process-global meter provider. Metric names come only from
``relay.observability.names``. Conversation and call ids are span attributes, never metric
attributes (unbounded cardinality).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Protocol

from relay.observability import instruments

type Attributes = Mapping[str, str | bool | int]


class VoiceMetrics(Protocol):
    def latency(self, name: str, value_ms: float, attributes: Attributes | None = None) -> None: ...

    def count(self, name: str, amount: int = 1, attributes: Attributes | None = None) -> None: ...

    def gauge_delta(self, name: str, delta: int, attributes: Attributes | None = None) -> None: ...


class OtelVoiceMetrics:
    def latency(self, name: str, value_ms: float, attributes: Attributes | None = None) -> None:
        instruments.latency_histogram(name).record(value_ms, attributes=dict(attributes or {}))

    def count(self, name: str, amount: int = 1, attributes: Attributes | None = None) -> None:
        instruments.counter(name).add(amount, attributes=dict(attributes or {}))

    def gauge_delta(self, name: str, delta: int, attributes: Attributes | None = None) -> None:
        instruments.up_down_counter(name).add(delta, attributes=dict(attributes or {}))
