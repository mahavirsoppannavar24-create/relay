"""In-memory OpenTelemetry SDK for asserting on spans and metrics.

The global providers can be installed only once per process, so the first call installs
them and later calls return the same recorder. Instruments created earlier through the API
are proxies and start recording once the providers are installed."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from functools import cache
from typing import Any

from opentelemetry import metrics, trace
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter


@dataclass(frozen=True)
class Recorder:
    reader: InMemoryMetricReader
    spans_exporter: InMemorySpanExporter

    def points(self, name: str) -> list[tuple[Mapping[str, Any], Any]]:
        """``(attributes, point)`` of every data point of metric ``name`` so far (cumulative
        temporality: a counter point's ``value`` is its running total)."""
        data = self.reader.get_metrics_data()
        out: list[tuple[Mapping[str, Any], Any]] = []
        for rm in data.resource_metrics if data else ():
            for sm in rm.scope_metrics:
                for metric in sm.metrics:
                    if metric.name == name:
                        out.extend((dict(p.attributes or {}), p) for p in metric.data.data_points)
        return out

    def count(self, name: str, **attrs: str) -> float:
        """Sum of counter totals, or histogram sample counts, whose attributes include
        ``attrs``."""
        total: float = 0
        for attributes, point in self.points(name):
            if all(attributes.get(k) == v for k, v in attrs.items()):
                value = getattr(point, "count", None)
                total += value if value is not None else getattr(point, "value", 0)
        return total

    def spans(self, name: str) -> list[ReadableSpan]:
        return [s for s in self.spans_exporter.get_finished_spans() if s.name == name]


@cache
def recorder() -> Recorder:
    reader = InMemoryMetricReader()
    metrics.set_meter_provider(MeterProvider(metric_readers=[reader]))
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    return Recorder(reader, exporter)
