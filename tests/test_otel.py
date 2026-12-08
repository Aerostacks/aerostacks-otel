"""Tests for aerostacks_otel.

OTel installs the global tracer/meter providers exactly once per process —
attempts to override are silently rejected with a warning. Tests that touch
the SDK are therefore consolidated into a single bootstrap test; pure-function
tests (endpoint resolution, propagator construction) stay isolated.
"""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _clear_env(monkeypatch):
    for var in (
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
        "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
        "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
        "OTEL_SERVICE_NAME",
    ):
        monkeypatch.delenv(var, raising=False)


# ---------------------------------------------------------------------------
# Pure-function tests
# ---------------------------------------------------------------------------


def test_resolve_default_endpoint():
    from aerostacks_otel import resolve_otlp_endpoint

    assert resolve_otlp_endpoint("traces") == "http://r2d2:4318/v1/traces"
    assert resolve_otlp_endpoint("metrics") == "http://r2d2:4318/v1/metrics"
    assert resolve_otlp_endpoint("logs") == "http://r2d2:4318/v1/logs"


def test_resolve_signal_specific_overrides_generic(monkeypatch):
    from aerostacks_otel import resolve_otlp_endpoint

    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://generic:1234")
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://traces-only:5678")
    assert resolve_otlp_endpoint("traces") == "http://traces-only:5678/v1/traces"
    assert resolve_otlp_endpoint("metrics") == "http://generic:1234/v1/metrics"


def test_resolve_strips_trailing_slash(monkeypatch):
    from aerostacks_otel import resolve_otlp_endpoint

    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318/")
    assert resolve_otlp_endpoint("traces") == "http://collector:4318/v1/traces"


def test_resolve_passes_through_full_path(monkeypatch):
    from aerostacks_otel import resolve_otlp_endpoint

    monkeypatch.setenv(
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://collector:4318/v1/traces"
    )
    assert resolve_otlp_endpoint("traces") == "http://collector:4318/v1/traces"


def test_resolve_signal_case_insensitive():
    from aerostacks_otel import resolve_otlp_endpoint

    assert resolve_otlp_endpoint("TRACES").endswith("/v1/traces")


def test_build_propagator_has_tracecontext_and_baggage():
    from opentelemetry.baggage.propagation import W3CBaggagePropagator
    from opentelemetry.propagators.composite import CompositePropagator
    from opentelemetry.trace.propagation.tracecontext import (
        TraceContextTextMapPropagator,
    )

    from aerostacks_otel import build_propagator

    propagator = build_propagator()
    assert isinstance(propagator, CompositePropagator)
    propagator_types = {type(p) for p in propagator._propagators}
    assert TraceContextTextMapPropagator in propagator_types
    assert W3CBaggagePropagator in propagator_types


# ---------------------------------------------------------------------------
# Callback queueing — exercises only module-private state
# ---------------------------------------------------------------------------


def test_register_post_otel_callback_defers_when_uninitialized():
    import aerostacks_otel._core as core
    from aerostacks_otel import register_post_otel_callback

    saved_initialized = core._OTEL_INITIALIZED
    saved_callbacks = list(core._POST_OTEL_CALLBACKS)
    core._OTEL_INITIALIZED = False
    core._POST_OTEL_CALLBACKS.clear()
    try:
        calls: list[str] = []
        register_post_otel_callback(lambda: calls.append("ran"))
        assert calls == []
        assert len(core._POST_OTEL_CALLBACKS) == 1
    finally:
        core._OTEL_INITIALIZED = saved_initialized
        core._POST_OTEL_CALLBACKS[:] = saved_callbacks


def test_register_post_otel_callback_runs_immediately_when_initialized():
    import aerostacks_otel._core as core
    from aerostacks_otel import register_post_otel_callback

    saved = core._OTEL_INITIALIZED
    core._OTEL_INITIALIZED = True
    try:
        calls: list[str] = []
        register_post_otel_callback(lambda: calls.append("ran"))
        assert calls == ["ran"]
    finally:
        core._OTEL_INITIALIZED = saved


# ---------------------------------------------------------------------------
# Bootstrap — must be the only test that calls setup_otel() because
# OTel's global providers are install-once per process.
# ---------------------------------------------------------------------------


def test_setup_otel_bootstraps_resource_idempotently_and_drains_callbacks(
    caplog, monkeypatch
):
    import logging

    from opentelemetry import trace

    try:
        import opentelemetry.exporter.otlp.proto.http.log_exporter as log_exporter
        from opentelemetry.sdk.logs.export import InMemoryLogRecordExporter
    except ModuleNotFoundError:
        from opentelemetry.exporter.otlp.proto.http import _log_exporter as log_exporter
        from opentelemetry.sdk._logs.export import InMemoryLogRecordExporter

    import aerostacks_otel._core as core
    from aerostacks_otel import register_post_otel_callback, setup_otel

    # Pre-register callbacks: one well-behaved, one raising.
    ran: list[str] = []

    def good() -> None:
        ran.append("good")

    def bad() -> None:
        raise RuntimeError("nope")

    # Force "uninitialized" to ensure both callbacks queue.
    core._OTEL_INITIALIZED = False
    core._POST_OTEL_CALLBACKS.clear()
    register_post_otel_callback(good)
    register_post_otel_callback(bad)
    assert len(core._POST_OTEL_CALLBACKS) == 2

    exporter = InMemoryLogRecordExporter()
    monkeypatch.setattr(log_exporter, "OTLPLogExporter", lambda **kwargs: exporter)
    test_logger = logging.Logger("bootstrap-test", level=logging.DEBUG)

    setup_otel(
        service_name="bootstrap-svc",
        enable_metrics=False,
        enable_logs=True,
        log_handler_registrar=test_logger.addHandler,
        resource_attributes={"probe.id": "probe-bootstrap"},
    )

    (handler,) = test_logger.handlers
    try:
        test_logger.debug("below handler threshold")
        test_logger.info("bootstrapped %s", "logs", extra={"probe.id": "test-probe"})
        handler.flush()
        (exported,) = exporter.get_finished_logs()
        assert exported.log_record.body == "bootstrapped logs"
        assert exported.log_record.attributes["probe.id"] == "test-probe"
        assert exported.resource.attributes["service.name"] == "bootstrap-svc"
    finally:
        test_logger.removeHandler(handler)
        handler.close()

    # Resource carries our extras.
    provider = trace.get_tracer_provider()
    resource = getattr(provider, "resource", None)
    assert resource is not None
    assert resource.attributes["service.name"] == "bootstrap-svc"
    assert resource.attributes["service.namespace"] == "aerostacks"
    assert resource.attributes["probe.id"] == "probe-bootstrap"

    # Both callbacks drained; bad one logged, not raised.
    assert ran == ["good"]
    assert core._POST_OTEL_CALLBACKS == []
    assert any("Post-OTel callback failed" in r.message for r in caplog.records)

    # Idempotency: second call doesn't raise and doesn't reset state.
    setup_otel(service_name="bootstrap-svc", enable_metrics=False, enable_logs=False)
    assert core._OTEL_INITIALIZED is True
