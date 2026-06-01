"""
Compatibility patches for OpenTelemetry on newer Python versions.

Importing this module applies the patches as a side effect.

Python 3.14 raises RuntimeError when a contextvars Token is reset twice.
opentelemetry-api up to ~1.40 doesn't guard for this in
ContextVarsRuntimeContext.detach, which causes spurious crashes during span
shutdown / re-entrant context manipulation. We patch detach() to swallow
RuntimeError, mirroring what upstream OTel will eventually ship.

See: https://github.com/open-telemetry/opentelemetry-python/issues/4310
"""

from __future__ import annotations

import contextlib
import sys

if sys.version_info >= (3, 14):
    from opentelemetry.context.contextvars_context import (  # noqa: E501
        ContextVarsRuntimeContext,
    )

    _original_detach = ContextVarsRuntimeContext.detach

    def _safe_detach(self: ContextVarsRuntimeContext, token) -> None:  # type: ignore[no-untyped-def]
        with contextlib.suppress(RuntimeError):
            _original_detach(self, token)

    ContextVarsRuntimeContext.detach = _safe_detach  # type: ignore[method-assign]
