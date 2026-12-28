"""Tests for the disk spool that buffers OTLP requests while offline."""

from __future__ import annotations

import gzip
import http.server
import os
import socket
import subprocess
import sys
import textwrap
import threading
import time
from pathlib import Path

import pytest

from aerostacks_otel._spool import Spool, SpoolingSender, SpoolLocked


class Collector:
    """A tiny OTLP/HTTP stand-in: records bodies, answers with ``status``."""

    def __init__(self) -> None:
        self.status = 200
        self.received: list[tuple[str, bytes]] = []
        collector = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers["Content-Length"]))
                assert self.headers["Content-Encoding"] == "gzip"
                body = gzip.decompress(body)
                if collector.status == 200:
                    collector.received.append((self.path, body))
                self.send_response(collector.status)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args: object) -> None:
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def url(self, signal: str) -> str:
        return f"http://127.0.0.1:{self.port}/v1/{signal}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def collector():
    c = Collector()
    yield c
    c.close()


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for(cond, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if cond():
            return
        time.sleep(0.02)
    raise AssertionError("condition not met in time")


def spooled(directory: Path) -> list[bytes]:
    return [p.read_bytes() for p in sorted(directory.glob("*.pb"))]


# ---------------------------------------------------------------------------
# Spool
# ---------------------------------------------------------------------------


def test_spool_is_fifo_and_survives_reopen(tmp_path):
    spool = Spool(tmp_path)
    for i in range(3):
        spool.append(f"req{i}".encode())
    item = spool.oldest()
    assert item is not None
    path, payload = item
    assert payload == b"req0"
    spool.remove(path)
    spool.close()

    reopened = Spool(tmp_path)
    assert len(reopened) == 2
    reopened.append(b"req3")
    assert spooled(tmp_path) == [b"req1", b"req2", b"req3"]


def test_spool_drops_oldest_beyond_size_cap(tmp_path):
    spool = Spool(tmp_path, max_bytes=10)
    for i in range(5):
        spool.append(f"{i}abcd".encode())  # 5 bytes each
    assert spooled(tmp_path) == [b"3abcd", b"4abcd"]
    assert spool.dropped == 3
    assert spool.size_bytes == 10


def test_spool_drops_requests_older_than_max_age(tmp_path):
    spool = Spool(tmp_path, max_age_seconds=3600)
    spool.append(b"old")
    spool.close()
    old = next(tmp_path.glob("*.pb"))
    stale = time.time() - 7200
    os.utime(old, (stale, stale))

    reopened = Spool(tmp_path, max_age_seconds=3600)
    reopened.append(b"new")
    assert spooled(tmp_path) == [b"new"]
    assert reopened.dropped == 1


def test_spool_is_exclusive_per_directory(tmp_path):
    spool = Spool(tmp_path)
    with pytest.raises(SpoolLocked):
        Spool(tmp_path)
    spool.close()
    Spool(tmp_path).close()


def test_spool_ignores_partial_writes_from_a_crash(tmp_path):
    (tmp_path / "00000000000000000007.tmp").write_bytes(b"half")
    spool = Spool(tmp_path)
    assert len(spool) == 0
    assert not list(tmp_path.glob("*.tmp"))


# ---------------------------------------------------------------------------
# SpoolingSender
# ---------------------------------------------------------------------------


def test_online_requests_go_straight_out_without_touching_disk(tmp_path, collector):
    sender = SpoolingSender("logs", collector.url("logs"), Spool(tmp_path))
    sender.submit(b"a")
    sender.submit(b"b")
    assert [body for _, body in collector.received] == [b"a", b"b"]
    assert spooled(tmp_path) == []
    sender.shutdown()


def test_offline_requests_are_spooled_and_drained_in_order(tmp_path, collector):
    collector.status = 503
    sender = SpoolingSender("logs", collector.url("logs"), Spool(tmp_path))
    for body in (b"1", b"2", b"3"):
        sender.submit(body)
    wait_for(lambda: len(spooled(tmp_path)) == 3)
    assert collector.received == []

    collector.status = 200
    wait_for(lambda: len(collector.received) == 3)
    sender.submit(b"4")  # queued behind the backlog, never ahead of it
    wait_for(lambda: len(collector.received) == 4)
    assert [body for _, body in collector.received] == [b"1", b"2", b"3", b"4"]
    wait_for(lambda: spooled(tmp_path) == [])
    sender.shutdown()


def test_unreachable_collector_spools_then_backlog_left_for_next_start(tmp_path):
    url = f"http://127.0.0.1:{free_port()}/v1/metrics"
    sender = SpoolingSender("metrics", url, Spool(tmp_path), timeout_seconds=0.5)
    sender.submit(b"x")
    sender.submit(b"y")
    sender.shutdown()
    assert spooled(tmp_path) == [b"x", b"y"]

    # A later process (after a reboot) finds the backlog and sends it.
    c = Collector()
    try:
        later = SpoolingSender("metrics", c.url("metrics"), Spool(tmp_path))
        wait_for(lambda: len(c.received) == 2)
        assert [body for _, body in c.received] == [b"x", b"y"]
        later.shutdown()
    finally:
        c.close()


def test_rejected_requests_are_dropped_not_retried(tmp_path, collector):
    collector.status = 400
    sender = SpoolingSender("traces", collector.url("traces"), Spool(tmp_path))
    sender.submit(b"bad")
    assert spooled(tmp_path) == []
    sender.shutdown()


# ---------------------------------------------------------------------------
# setup_otel end to end (in a subprocess: OTel providers are process-global)
# ---------------------------------------------------------------------------


def test_setup_otel_spools_logs_while_offline_and_replays_them(tmp_path):
    port = free_port()
    spool_dir = tmp_path / "spool"
    script = textwrap.dedent(
        f"""
        import logging, time
        from aerostacks_otel import setup_otel
        setup_otel(service_name="spool-e2e", enable_traces=False,
                   enable_metrics=False, enable_logs=True,
                   spool_dir={str(spool_dir)!r})
        log = logging.getLogger("e2e")
        log.setLevel(logging.INFO)
        log.warning("while offline")
        from opentelemetry import _logs
        _logs.get_logger_provider().force_flush(5000)
        """
    )
    env = {
        **os.environ,
        "OTEL_EXPORTER_OTLP_ENDPOINT": f"http://127.0.0.1:{port}",
        "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src"),
    }
    subprocess.run([sys.executable, "-c", script], env=env, check=True, timeout=60)
    # The record, plus the sender's own "unreachable; spooling" warning.
    files = list((spool_dir / "logs").glob("*.pb"))
    assert len(files) >= 1

    from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
        ExportLogsServiceRequest,
    )

    c = Collector()
    try:
        sender = SpoolingSender("logs", c.url("logs"), Spool(spool_dir / "logs"))
        wait_for(lambda: len(c.received) == len(files))
        sender.shutdown()
    finally:
        c.close()
    assert {path for path, _ in c.received} == {"/v1/logs"}
    requests = [ExportLogsServiceRequest.FromString(body) for _, body in c.received]
    records = {
        r.body.string_value: r
        for req in requests
        for rl in req.resource_logs
        for sl in rl.scope_logs
        for r in sl.log_records
    }
    assert "while offline" in records
    assert records["while offline"].time_unix_nano > 0
    assert any("unreachable; spooling" in body for body in records)
    attrs = {
        a.key: a.value.string_value
        for a in requests[0].resource_logs[0].resource.attributes
    }
    assert attrs["service.name"] == "spool-e2e"
    assert list((spool_dir / "logs").glob("*.pb")) == []


def test_setup_otel_spools_metrics_and_traces_while_offline(tmp_path):
    port = free_port()
    spool_dir = tmp_path / "spool"
    script = textwrap.dedent(
        f"""
        from aerostacks_otel import setup_otel
        setup_otel(service_name="spool-e2e", enable_traces=True,
                   enable_metrics=True, enable_logs=False,
                   metric_export_interval_millis=60000,
                   spool_dir={str(spool_dir)!r})
        from opentelemetry import metrics, trace
        metrics.get_meter("e2e").create_counter("spool_test_total").add(3)
        with trace.get_tracer("e2e").start_as_current_span("offline-span"):
            pass
        metrics.get_meter_provider().force_flush(5000)
        trace.get_tracer_provider().force_flush(5000)
        """
    )
    env = {
        **os.environ,
        "OTEL_EXPORTER_OTLP_ENDPOINT": f"http://127.0.0.1:{port}",
        "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src"),
    }
    subprocess.run([sys.executable, "-c", script], env=env, check=True, timeout=60)

    from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import (
        ExportMetricsServiceRequest,
    )
    from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
        ExportTraceServiceRequest,
    )

    metric_points = [
        (m.name, p.as_int)
        for body in spooled(spool_dir / "metrics")
        for rm in ExportMetricsServiceRequest.FromString(body).resource_metrics
        for sm in rm.scope_metrics
        for m in sm.metrics
        for p in m.sum.data_points
    ]
    assert ("spool_test_total", 3) in metric_points
    span_names = [
        s.name
        for body in spooled(spool_dir / "traces")
        for rs in ExportTraceServiceRequest.FromString(body).resource_spans
        for ss in rs.scope_spans
        for s in ss.spans
    ]
    assert span_names == ["offline-span"]


def test_unusable_spool_dir_falls_back_to_plain_export(tmp_path, caplog):
    from aerostacks_otel._core import _SpoolConfig

    blocker = tmp_path / "file"
    blocker.write_text("not a directory")
    config = _SpoolConfig(blocker / "spool", 1024, 60)
    with caplog.at_level("WARNING"):
        assert config.sender("logs") is None
    assert "unusable" in caplog.text
