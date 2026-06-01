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
