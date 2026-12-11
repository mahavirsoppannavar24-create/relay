"""Process telemetry: structured JSON logs and, when configured, OpenTelemetry export.

Logs: one JSON object per line with timestamp, level, logger, message and the identifiers a
component attached through ``extra`` (conversation, request, call session, inbox/outbox ids,
error codes). Other ``extra`` keys are dropped rather than serialised, because a free-form
field is how message bodies and phone numbers end up in log storage; components must not
put personal data in log messages themselves either.

Traces and metrics: the libraries use only the OpenTelemetry API. When
``RELAY_OBSERVABILITY__OTLP_ENDPOINT`` is set, this module installs the SDK providers with
OTLP/HTTP exporters (``<endpoint>/v1/traces``, ``<endpoint>/v1/metrics``); otherwise every
instrument stays a no-op.
"""

from __future__ import annotations

import json
import logging
import sys
import traceback
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from relay.config.settings import ObservabilitySettings

_STANDARD_ATTRS = frozenset(
    logging.LogRecord("", 0, "", 0, "", None, None).__dict__.keys() | {"message", "asctime"}
)
ALLOWED_EXTRA = frozenset(
    {
        "error",
        "error_code",
        "failures",
        "loop",
        "delay_s",
        "path",
        "method",
        "status",
        "tool",
        "event",
        "outcome",
        "duplicate",
        "category",
        "severity",
        "carrier",
        "provider",
        "stage",
        "attempts",
        "kid",
        "subscribers",
        "role",
        "action",
        "calls",
    }
)


def _allowed(key: str) -> bool:
    return key in ALLOWED_EXTRA or key.endswith("_id") or key.endswith("_sid") or key == "id"


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        for key, value in record.__dict__.items():
            if key in _STANDARD_ATTRS or key in entry or not _allowed(key):
                continue
            entry[key] = value if isinstance(value, str | int | float | bool | None) else str(value)
        if record.exc_info and record.exc_info[0] is not None:
            # Type and traceback only: exception messages from providers can quote payloads.
            # ``format_tb`` renders the frames without the exception's message line.
            entry["exc_type"] = record.exc_info[0].__name__
            entry["traceback"] = "".join(traceback.format_tb(record.exc_info[2]))
        return json.dumps(entry, ensure_ascii=False, separators=(",", ":"))


def configure_logging(settings: ObservabilitySettings) -> None:
    handler = logging.StreamHandler(sys.stderr)
    if settings.log_json:
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    root = logging.getLogger()
    for existing in list(root.handlers):
        root.removeHandler(existing)
    root.addHandler(handler)
    root.setLevel(settings.log_level.upper())
    # Library loggers that log request lines with full URLs (query strings can carry
    # provider parameters) stay at WARNING.
    for noisy in ("httpx", "httpcore", "uvicorn.access"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def configure_telemetry(settings: ObservabilitySettings, *, role: str) -> Callable[[], None]:
    """Install OTLP exporters if configured; returns the shutdown function (flushes)."""
    if not settings.otlp_endpoint:
        return lambda: None
    from opentelemetry import metrics, trace
    from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    base = settings.otlp_endpoint.rstrip("/")
    resource = Resource.create(
        {"service.name": settings.service_name, "service.namespace": "relay", "relay.role": role}
    )
    tracer_provider = TracerProvider(resource=resource)
    tracer_provider.add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=f"{base}/v1/traces"))
    )
    trace.set_tracer_provider(tracer_provider)
    meter_provider = MeterProvider(
        resource=resource,
        metric_readers=[
            PeriodicExportingMetricReader(OTLPMetricExporter(endpoint=f"{base}/v1/metrics"))
        ],
    )
    metrics.set_meter_provider(meter_provider)

    def shutdown() -> None:
        tracer_provider.shutdown()
        meter_provider.shutdown()

    return shutdown
