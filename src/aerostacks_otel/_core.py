"""Core OTel bootstrap shared by Aerostacks Python services."""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any

from opentelemetry import trace
from opentelemetry.baggage.propagation import W3CBaggagePropagator
from opentelemetry.propagate import set_global_textmap
from opentelemetry.propagators.composite import CompositePropagator
from opentelemetry.propagators.textmap import TextMapPropagator
from opentelemetry.sdk.resources import Resource
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

if TYPE_CHECKING:
    from flask import Flask

logger = logging.getLogger(__name__)

DEFAULT_OTLP_ENDPOINT = "http://r2d2:4318"
DEFAULT_NAMESPACE = "aerostacks"
DEFAULT_LOG_FLUSH_TIMEOUT_MILLIS = 1000
DEFAULT_METRIC_EXPORT_INTERVAL_MILLIS = 5000

# Module-level state.
_OTEL_INITIALIZED = False
_HTTPX_INSTRUMENTED = False
_INSTRUMENTED_FLASK_APPS: set[int] = set()
_POST_OTEL_CALLBACKS: list[Callable[[], None]] = []


def resolve_otlp_endpoint(
    signal: str,
    *,
    default: str = DEFAULT_OTLP_ENDPOINT,
) -> str:
    """Resolve the OTLP HTTP endpoint for a given signal.

    Lookup order:
        1. ``OTEL_EXPORTER_OTLP_<SIGNAL>_ENDPOINT``
        2. ``OTEL_EXPORTER_OTLP_ENDPOINT``
        3. ``default`` (defaults to ``http://r2d2:4318``)

    If the resolved value already ends in ``/v1/<signal>`` it is returned
    as-is; otherwise ``/v1/<signal>`` is appended.
    """
    signal = signal.lower()
    endpoint = os.environ.get(
        f"OTEL_EXPORTER_OTLP_{signal.upper()}_ENDPOINT"
    ) or os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", default)
    endpoint = endpoint.rstrip("/")
    if endpoint.endswith(f"/v1/{signal}"):
        return endpoint
    return f"{endpoint}/v1/{signal}"


def build_propagator() -> TextMapPropagator:
    """Composite propagator with W3C TraceContext + Baggage."""
    return CompositePropagator(
        [TraceContextTextMapPropagator(), W3CBaggagePropagator()]
    )


def _build_resource(
    service_name: str,
    namespace: str,
    extras: Mapping[str, Any] | None,
) -> Resource:
    attrs: dict[str, Any] = {
        "service.name": os.environ.get("OTEL_SERVICE_NAME", service_name),
        "service.namespace": namespace,
    }
    if extras:
        attrs.update(extras)
    return Resource.create(attrs)


def _setup_tracing(resource: Resource) -> None:
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(resource=resource)
    provider.add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=resolve_otlp_endpoint("traces")))
    )
    trace.set_tracer_provider(provider)


def _setup_metrics(
    resource: Resource,
    export_interval_millis: int,
) -> None:
    from opentelemetry.exporter.otlp.proto.http.metric_exporter import (
        OTLPMetricExporter,
    )
    from opentelemetry.metrics import set_meter_provider
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import (
        PeriodicExportingMetricReader,
    )

    exporter = OTLPMetricExporter(endpoint=resolve_otlp_endpoint("metrics"))
    reader = PeriodicExportingMetricReader(
        exporter, export_interval_millis=export_interval_millis
    )
    set_meter_provider(MeterProvider(resource=resource, metric_readers=[reader]))


def _setup_logs(
    resource: Resource,
    flush_timeout_millis: int,
    handler_registrar: Callable[[logging.Handler], None] | None,
    log_level: int,
) -> None:
    from opentelemetry.instrumentation.logging.handler import LoggingHandler

    try:
        from opentelemetry.logs import set_logger_provider
    except ModuleNotFoundError as exc:
        if exc.name != "opentelemetry.logs":
            raise
        # OpenTelemetry 1.45 still exposes logs through the underscored modules.
        from opentelemetry._logs import set_logger_provider
        from opentelemetry.exporter.otlp.proto.http._log_exporter import (
            OTLPLogExporter,
        )
        from opentelemetry.sdk._logs import LoggerProvider
        from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
    else:
        from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter
        from opentelemetry.sdk.logs import LoggerProvider
        from opentelemetry.sdk.logs.export import BatchLogRecordProcessor

    provider = LoggerProvider(resource=resource)
    set_logger_provider(provider)
    provider.add_log_record_processor(
        BatchLogRecordProcessor(OTLPLogExporter(endpoint=resolve_otlp_endpoint("logs")))
    )

    class _BoundedFlushHandler(LoggingHandler):
        def flush(self) -> None:
            provider.force_flush(timeout_millis=flush_timeout_millis)

    handler = _BoundedFlushHandler(
        level=log_level, logger_provider=provider, log_code_attributes=True
    )
    if handler_registrar is not None:
        handler_registrar(handler)
    else:
        logging.getLogger().addHandler(handler)


def _instrument_flask_app(app: Flask) -> None:
    from opentelemetry.instrumentation.flask import FlaskInstrumentor

    app_id = id(app)
    if app_id in _INSTRUMENTED_FLASK_APPS:
        return
    FlaskInstrumentor().instrument_app(app)
    _INSTRUMENTED_FLASK_APPS.add(app_id)


def _instrument_httpx_globally() -> None:
    global _HTTPX_INSTRUMENTED
    if _HTTPX_INSTRUMENTED:
        return
    from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor

    HTTPXClientInstrumentor().instrument()
    _HTTPX_INSTRUMENTED = True


def setup_otel(
    *,
    service_name: str,
    namespace: str = DEFAULT_NAMESPACE,
    app: Flask | None = None,
    enable_traces: bool = True,
    enable_metrics: bool = True,
    enable_logs: bool = False,
    instrument_httpx: bool = False,
    resource_attributes: Mapping[str, Any] | None = None,
    log_handler_registrar: Callable[[logging.Handler], None] | None = None,
    log_level: int = logging.INFO,
    log_flush_timeout_millis: int = DEFAULT_LOG_FLUSH_TIMEOUT_MILLIS,
    metric_export_interval_millis: int = DEFAULT_METRIC_EXPORT_INTERVAL_MILLIS,
) -> None:
    """Initialize OpenTelemetry once for the calling service.

    Args:
        service_name: Logical service name (overridden by ``OTEL_SERVICE_NAME``).
        namespace: ``service.namespace`` resource attribute (default ``aerostacks``).
        app: Optional Flask app to instrument. May be passed on subsequent
            calls to instrument additional apps without reinitializing OTel.
        enable_traces: Set up tracer provider with OTLP/HTTP span exporter.
        enable_metrics: Set up meter provider with OTLP/HTTP metric exporter.
        enable_logs: Set up logger provider with OTLP/HTTP log exporter and
            attach a bounded-flush handler.
        instrument_httpx: Auto-instrument outbound HTTPX clients.
        resource_attributes: Extra attributes merged into the OTel ``Resource``.
        log_handler_registrar: Callable invoked with the logging handler so the
            caller can decide where to attach it. Defaults to attaching to the
            root logger.
        log_level: Level passed to the logging handler.
        log_flush_timeout_millis: Cap on the synchronous force_flush invoked
            by the logging handler.
        metric_export_interval_millis: Periodic metric export interval.

    Idempotent: subsequent calls only run Flask app instrumentation and
    invoke any pending post-init callbacks.
    """
    global _OTEL_INITIALIZED

    if not _OTEL_INITIALIZED:
        resource = _build_resource(service_name, namespace, resource_attributes)
        if enable_traces:
            _setup_tracing(resource)
        if enable_metrics:
            _setup_metrics(resource, metric_export_interval_millis)
        if enable_logs:
            _setup_logs(
                resource,
                log_flush_timeout_millis,
                log_handler_registrar,
                log_level,
            )
        set_global_textmap(build_propagator())
        _OTEL_INITIALIZED = True

    if instrument_httpx:
        _instrument_httpx_globally()

    if app is not None:
        _instrument_flask_app(app)

    # Drain any callbacks queued before OTel was ready.
    pending, _POST_OTEL_CALLBACKS[:] = list(_POST_OTEL_CALLBACKS), []
    for cb in pending:
        try:
            cb()
        except Exception:
            logger.exception("Post-OTel callback failed: %r", cb)


def register_post_otel_callback(callback: Callable[[], None]) -> None:
    """Run ``callback`` immediately if OTel is up, otherwise on next setup_otel().

    Useful for code that wants to register observable gauges / instruments
    but may execute before the meter provider is installed.
    """
    if _OTEL_INITIALIZED:
        try:
            callback()
        except Exception:
            logger.exception("Post-OTel callback failed: %r", callback)
        return
    _POST_OTEL_CALLBACKS.append(callback)
