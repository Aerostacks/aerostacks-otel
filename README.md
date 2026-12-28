# aerostacks-otel

Shared OpenTelemetry bootstrap for Aerostacks Python services.

Consolidates the OTel setup boilerplate that was previously duplicated across
`synapse`, `processing-worker`, and `anchor`:

- Endpoint resolution (`OTEL_EXPORTER_OTLP_<SIGNAL>_ENDPOINT` falling back to
  `OTEL_EXPORTER_OTLP_ENDPOINT`, then `http://r2d2:4318`).
- Resource construction (`service.name`, `service.namespace=aerostacks`,
  optional probe ID and arbitrary extras).
- Composite W3C trace-context + baggage propagator.
- Selective enablement of traces / metrics / logs so each service only pays
  for what it uses.
- The Python 3.14 `ContextVarsRuntimeContext.detach` reentrant-token monkey
  patch (applied as a side effect of importing this package).

## Install

```bash
uv add aerostacks-otel                 # minimal: traces + metrics + logs over HTTP/OTLP
uv add aerostacks-otel[flask]          # adds Flask auto-instrumentation
uv add aerostacks-otel[httpx]          # adds outbound HTTPX instrumentation
```

## Usage

```python
from aerostacks_otel import setup_otel

# Workers / CLI services (no Flask)
setup_otel(service_name="processing-worker", instrument_httpx=True)

# Flask apps
from flask import Flask
app = Flask(__name__)
setup_otel(
    service_name="synapse",
    app=app,
    enable_logs=True,
    resource_attributes={"probe.id": PROBE_ID},
)

# Metrics-only services
setup_otel(service_name="anchor", enable_traces=False, enable_logs=False)
```

`setup_otel` is idempotent — calling it multiple times is a no-op after the
first successful initialization. Flask apps that have already been
instrumented are tracked by `id()` so a second call won't double-wrap.

## Endpoint resolution

For each signal type (`traces`, `metrics`, `logs`), the endpoint is resolved
in the following order:

1. `OTEL_EXPORTER_OTLP_<SIGNAL>_ENDPOINT` (e.g. `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`)
2. `OTEL_EXPORTER_OTLP_ENDPOINT`
3. `http://r2d2:4318` (Aerostacks default)

If the resolved value already ends in `/v1/<signal>` it's used as-is;
otherwise `/v1/<signal>` is appended.

## Compression

Every OTLP request is sent gzip-compressed, about a tenth of its size: probes
export over mobile data.

## Offline buffering (spool)

A probe can be off the network for hours. The stock OTLP exporters keep a
small in-memory queue and drop the rest, so that period never reaches Grafana.
Pass `spool_dir` (or set `AEROSTACKS_OTEL_SPOOL_DIR`) to buffer it on disk:

```python
setup_otel(service_name="synapse", enable_logs=True, spool_dir="/logs/otel-spool")
```

- **Online:** each batch is posted directly, as without a spool. Nothing is
  written to disk.
- **Offline:** when a post fails with a connection error, a timeout, or HTTP
  408/429/5xx, the encoded OTLP request goes to `<spool_dir>/<signal>/`
  instead. While anything is waiting there, newer batches queue behind it so
  backends receive them in order.
- **Back online:** a background thread retries the oldest request with
  backoff (1 s to 60 s) and drains the backlog oldest-first, keeping the
  original timestamps. Requests left from before a restart or reboot are
  sent too.
- **Limits:** `spool_max_bytes` per signal (default 128 MiB) and
  `spool_max_age_seconds` (default 7 days); the oldest requests are dropped
  first. HTTP 4xx other than 408/429 means the collector will never accept
  that request, so it is dropped rather than retried.
- One process per spool directory (`flock`). A second process pointed at the
  same directory logs a warning and exports without spooling.

Backends must accept out-of-order data for the replay to land. On r2d2,
Prometheus has `out_of_order_time_window: 7d` and Loki a one-week window
(`ingester.max_chunk_age: 336h`); Tempo accepts old spans as they are.
