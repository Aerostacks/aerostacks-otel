"""Core OTel bootstrap shared by Aerostacks Python services."""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from opentelemetry import trace
from opentelemetry.baggage.propagation import W3CBaggagePropagator
from opentelemetry.exporter.otlp.proto.http import Compression
from opentelemetry.propagate import set_global_textmap
from opentelemetry.propagators.composite import CompositePropagator
from opentelemetry.propagators.textmap import TextMapPropagator
from opentelemetry.sdk.resources import Resource
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from ._spool import (
    DEFAULT_MAX_AGE_SECONDS,
    DEFAULT_MAX_BYTES,
    Spool,
    SpoolingSender,
    SpoolLocked,
)

if TYPE_CHECKING:
    from flask import Flask

logger = logging.getLogger(__name__)

DEFAULT_OTLP_ENDPOINT = "http://r2d2:4318"
DEFAULT_NAMESPACE = "aerostacks"
DEFAULT_LOG_FLUSH_TIMEOUT_MILLIS = 1000
DEFAULT_METRIC_EXPORT_INTERVAL_MILLIS = 5000
SPOOL_DIR_ENV = "AEROSTACKS_OTEL_SPOOL_DIR"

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


@dataclass(frozen=True)
class _SpoolConfig:
    directory: Path
    max_bytes: int
    max_age_seconds: float

    def sender(self, signal: str) -> SpoolingSender | None:
        """A sender spooling under ``<directory>/<signal>``, or None when
        another process holds that directory or it cannot be created."""
        try:
            spool = Spool(
                self.directory / signal,
                max_bytes=self.max_bytes,
                max_age_seconds=self.max_age_seconds,
            )
        except SpoolLocked:
            logger.warning(
                "OTLP %s spool %s is in use by another process; exporting "
                "without spooling",
                signal,
                self.directory / signal,
            )
            return None
        except OSError as exc:
            logger.warning(
                "OTLP %s spool %s is unusable (%s); exporting without spooling",
                signal,
                self.directory / signal,
                exc,
            )
            return None
        return SpoolingSender(signal, resolve_otlp_endpoint(signal), spool)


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


def _setup_tracing(resource: Resource, spool: _SpoolConfig | None) -> None:
    from opentelemetry.exporter.otlp.proto.common.trace_encoder import encode_spans
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExportResult

    sender = spool.sender("traces") if spool else None
    if sender is None:
        exporter = OTLPSpanExporter(
            endpoint=resolve_otlp_endpoint("traces"), compression=Compression.Gzip
        )
    else:

        class _SpoolingSpanExporter(OTLPSpanExporter):
            def __init__(self, sender: SpoolingSender) -> None:
                super().__init__(endpoint=sender.endpoint)
                self._sender = sender

            def export(self, spans):  # type: ignore[override]
                self._sender.submit(encode_spans(spans).SerializeToString())
                return SpanExportResult.SUCCESS

            def force_flush(self, timeout_millis: int = 30000) -> bool:
                return True  # spooled requests are already durable

            def shutdown(self) -> None:
                self._sender.shutdown()
                super().shutdown()

        exporter = _SpoolingSpanExporter(sender)
    provider = TracerProvider(resource=resource)
    provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)


def _setup_metrics(
    resource: Resource,
    export_interval_millis: int,
    spool: _SpoolConfig | None,
) -> None:
    from opentelemetry.exporter.otlp.proto.common.metrics_encoder import (
        encode_metrics,
    )
    from opentelemetry.exporter.otlp.proto.http.metric_exporter import (
        OTLPMetricExporter,
    )
    from opentelemetry.metrics import set_meter_provider
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import (
        MetricExportResult,
        PeriodicExportingMetricReader,
    )

    sender = spool.sender("metrics") if spool else None
    if sender is None:
        exporter = OTLPMetricExporter(
            endpoint=resolve_otlp_endpoint("metrics"), compression=Compression.Gzip
        )
    else:

        class _SpoolingMetricExporter(OTLPMetricExporter):
            # Subclassed for the stock temporality and aggregation preferences.
            def __init__(self, sender: SpoolingSender) -> None:
                super().__init__(endpoint=sender.endpoint)
                self._sender = sender

            def export(self, metrics_data, timeout_millis=10000, **kwargs):  # type: ignore[override]
                self._sender.submit(encode_metrics(metrics_data).SerializeToString())
                return MetricExportResult.SUCCESS

            def force_flush(self, timeout_millis: float = 10000) -> bool:
                return True

            def shutdown(self, timeout_millis: float = 30000, **kwargs) -> None:
                self._sender.shutdown()
                super().shutdown(timeout_millis=timeout_millis)

        exporter = _SpoolingMetricExporter(sender)
    reader = PeriodicExportingMetricReader(
        exporter, export_interval_millis=export_interval_millis
    )
    set_meter_provider(MeterProvider(resource=resource, metric_readers=[reader]))


def _setup_logs(
    resource: Resource,
    flush_timeout_millis: int,
    handler_registrar: Callable[[logging.Handler], None] | None,
    log_level: int,
    spool: _SpoolConfig | None,
) -> None:
    from opentelemetry.exporter.otlp.proto.common._log_encoder import encode_logs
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
        from opentelemetry.sdk._logs.export import LogExportResult as _Result
    else:
        from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter
        from opentelemetry.sdk.logs import LoggerProvider
        from opentelemetry.sdk.logs.export import BatchLogRecordProcessor
        from opentelemetry.sdk.logs.export import LogRecordExportResult as _Result

    sender = spool.sender("logs") if spool else None
    if sender is None:
        exporter = OTLPLogExporter(
            endpoint=resolve_otlp_endpoint("logs"), compression=Compression.Gzip
        )
    else:

        class _SpoolingLogExporter(OTLPLogExporter):
            def __init__(self, sender: SpoolingSender) -> None:
                super().__init__(endpoint=sender.endpoint)
                self._sender = sender

            def export(self, batch):  # type: ignore[override]
                self._sender.submit(encode_logs(batch).SerializeToString())
                return _Result.SUCCESS

            def force_flush(self, timeout_millis: int = 10000) -> bool:
                return True

            def shutdown(self, *args: Any, **kwargs: Any) -> None:
                self._sender.shutdown()
                super().shutdown(*args, **kwargs)

        exporter = _SpoolingLogExporter(sender)
    provider = LoggerProvider(resource=resource)
    set_logger_provider(provider)
    provider.add_log_record_processor(BatchLogRecordProcessor(exporter))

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
    spool_dir: str | os.PathLike[str] | None = None,
    spool_max_bytes: int = DEFAULT_MAX_BYTES,
    spool_max_age_seconds: float = DEFAULT_MAX_AGE_SECONDS,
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
        spool_dir: Directory to buffer OTLP requests in while the collector is
            unreachable (one subdirectory per signal); they are sent, oldest
            first and with their original timestamps, once it answers again,
            including after a restart. Falls back to ``AEROSTACKS_OTEL_SPOOL_DIR``.
            Unset: no spooling (the stock exporters drop what they cannot send).
            Online, requests are posted directly and nothing is written to disk.
        spool_max_bytes: Size cap per signal; the oldest requests are dropped
            beyond it.
        spool_max_age_seconds: Requests older than this are dropped (default
            7 days, the out-of-order window of the Aerostacks Loki and
            Prometheus).

    Idempotent: subsequent calls only run Flask app instrumentation and
    invoke any pending post-init callbacks.
    """
    global _OTEL_INITIALIZED

    if not _OTEL_INITIALIZED:
        resource = _build_resource(service_name, namespace, resource_attributes)
        spool_root = spool_dir or os.environ.get(SPOOL_DIR_ENV) or None
        spool = (
            _SpoolConfig(Path(spool_root), spool_max_bytes, spool_max_age_seconds)
            if spool_root
            else None
        )
        if enable_traces:
            _setup_tracing(resource, spool)
        if enable_metrics:
            _setup_metrics(resource, metric_export_interval_millis, spool)
        if enable_logs:
            _setup_logs(
                resource,
                log_flush_timeout_millis,
                log_handler_registrar,
                log_level,
                spool,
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
