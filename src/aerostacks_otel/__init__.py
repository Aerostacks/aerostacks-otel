"""
Shared OpenTelemetry bootstrap for Aerostacks Python services.

Public API:
    setup_otel(...)         - idempotent OTel initialization
    resolve_otlp_endpoint() - shared endpoint resolution helper
    build_propagator()      - W3C TraceContext + Baggage composite

Importing this package applies the Python 3.14 detach() reentrancy
patch as a side effect, so it must be imported before any module that
constructs an OTel context.
"""

from __future__ import annotations

# Apply the Python 3.14 detach() patch first; this must run before any
# other module pulls in opentelemetry.context internals.
from . import _compat  # noqa: F401  (import-for-side-effect)
from ._core import (
    build_propagator,
    register_post_otel_callback,
    resolve_otlp_endpoint,
    setup_otel,
)

__all__ = [
    "build_propagator",
    "register_post_otel_callback",
    "resolve_otlp_endpoint",
    "setup_otel",
]

__version__ = "0.1.0"
