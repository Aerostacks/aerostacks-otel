"""Disk-backed buffering for OTLP exports while the collector is unreachable.

A probe can lose its uplink for hours. The stock OTLP exporters keep at most a
small in-memory queue and drop everything else, so the telemetry for exactly
the interesting period never arrives. With a spool directory configured, each
signal (logs, metrics, traces) gets a :class:`Spool` and a
:class:`SpoolingSender`:

* Online, a batch is posted directly, exactly as before; nothing touches the
  disk (probes run on SD cards).
* When a post fails with a retriable error (connection error, timeout, HTTP
  408, 429 or 5xx), the encoded OTLP request is written to the spool instead.
  While anything is spooled, newer batches queue behind it so the backends
  receive them in order.
* A background thread retries the oldest spooled request with exponential
  backoff (1 s to 60 s) and drains the backlog oldest-first once the collector
  answers. Requests left over from before a restart or reboot are sent too.
* The spool is capped by size and by age; the oldest requests are dropped
  first. The default age cap (7 days) matches the out-of-order windows the
  Aerostacks Loki and Prometheus accept.

Each request keeps its original timestamps, so replayed data lands where it
belongs in Grafana. Every spool directory is guarded by an exclusive
``flock``; a second process pointed at the same directory leaves it alone and
exports without spooling.
"""

from __future__ import annotations

import collections
import contextlib
import fcntl
import gzip
import logging
import os
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import requests

logger = logging.getLogger(__name__)

DEFAULT_MAX_BYTES = 128 * 1024 * 1024
DEFAULT_MAX_AGE_SECONDS = 7 * 24 * 3600
DEFAULT_TIMEOUT_SECONDS = 5.0
MIN_BACKOFF_SECONDS = 1.0
MAX_BACKOFF_SECONDS = 60.0
_SUFFIX = ".pb"


class SpoolLocked(RuntimeError):
    """Another process holds the spool directory."""


@dataclass(frozen=True)
class _Entry:
    path: Path
    size: int
    created: float


class Spool:
    """A FIFO of encoded OTLP requests in one directory.

    Files are named by a zero-padded sequence number, so name order is
    arrival order, and written through a temporary file plus ``os.replace``
    so a crash never leaves a half-written request behind.
    """

    def __init__(
        self,
        directory: str | os.PathLike[str],
        *,
        max_bytes: int = DEFAULT_MAX_BYTES,
        max_age_seconds: float = DEFAULT_MAX_AGE_SECONDS,
    ) -> None:
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.max_bytes = max_bytes
        self.max_age_seconds = max_age_seconds
        self._lock_file = open(self.directory / ".lock", "a+")  # noqa: SIM115
        try:
            fcntl.flock(self._lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self._lock_file.close()
            raise SpoolLocked(str(self.directory)) from None
        self._mutex = threading.Lock()
        self._entries: collections.deque[_Entry] = collections.deque()
        self._bytes = 0
        self.dropped = 0
        for tmp in self.directory.glob("*.tmp"):
            tmp.unlink(missing_ok=True)
        for path in sorted(self.directory.glob(f"*{_SUFFIX}")):
            stat = path.stat()
            self._entries.append(_Entry(path, stat.st_size, stat.st_mtime))
            self._bytes += stat.st_size
        last = self._entries[-1].path.stem if self._entries else ""
        self._seq = int(last) + 1 if last.isdigit() else 0
        with self._mutex:
            self._enforce_limits()

    def __len__(self) -> int:
        with self._mutex:
            return len(self._entries)

    @property
    def size_bytes(self) -> int:
        with self._mutex:
            return self._bytes

    def append(self, payload: bytes) -> None:
        with self._mutex:
            path = self.directory / f"{self._seq:020d}{_SUFFIX}"
            self._seq += 1
            tmp = path.with_suffix(".tmp")
            with open(tmp, "wb") as f:
                f.write(payload)
            os.replace(tmp, path)
            self._entries.append(_Entry(path, len(payload), time.time()))
            self._bytes += len(payload)
            self._enforce_limits()

    def oldest(self) -> tuple[Path, bytes] | None:
        """The oldest request and its bytes, or None when the spool is empty."""
        with self._mutex:
            self._enforce_limits()
            while self._entries:
                entry = self._entries[0]
                try:
                    return entry.path, entry.path.read_bytes()
                except FileNotFoundError:
                    self._pop_left()
            return None

    def remove(self, path: Path) -> None:
        with self._mutex:
            if self._entries and self._entries[0].path == path:
                self._pop_left()

    def close(self) -> None:
        with contextlib.suppress(OSError):
            fcntl.flock(self._lock_file, fcntl.LOCK_UN)
        self._lock_file.close()

    def _pop_left(self) -> None:
        entry = self._entries.popleft()
        self._bytes -= entry.size
        entry.path.unlink(missing_ok=True)

    def _enforce_limits(self) -> None:
        cutoff = time.time() - self.max_age_seconds
        while self._entries and (
            self._entries[0].created < cutoff or self._bytes > self.max_bytes
        ):
            self._pop_left()
            self.dropped += 1


class SpoolingSender:
    """Posts encoded OTLP requests, spooling them while the collector is down."""

    def __init__(
        self,
        signal: str,
        endpoint: str,
        spool: Spool,
        *,
        timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] | None = None,
    ) -> None:
        self.signal = signal
        self.endpoint = endpoint
        self.spool = spool
        self.timeout_seconds = timeout_seconds
        self._session = session or requests.Session()
        self._session.headers.setdefault("Content-Type", "application/x-protobuf")
        self._session.headers["Content-Encoding"] = "gzip"
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._offline = len(spool) > 0
        self.sent_from_spool = 0
        self._thread = threading.Thread(
            target=self._drain_loop,
            name=f"aerostacks-otel-spool-{signal}",
            daemon=True,
        )
        self._thread.start()

    def submit(self, payload: bytes) -> None:
        """Send ``payload`` now, or spool it behind anything already waiting."""
        if not self._offline and len(self.spool) == 0:
            outcome = self._post(payload)
            if outcome != "retry":
                return
            self._go_offline()
        try:
            self.spool.append(payload)
        except OSError as exc:
            self.spool.dropped += 1
            logger.warning("OTLP %s: cannot spool a request: %s", self.signal, exc)
            return
        self._wake.set()

    def shutdown(self, timeout_seconds: float = 5.0) -> None:
        self._stop.set()
        self._wake.set()
        self._thread.join(timeout_seconds)
        self.spool.close()

    def _post(self, payload: bytes) -> str:
        """'ok', 'drop' (the collector rejected it for good) or 'retry'."""
        # Compressed here, not in the spool: requests an earlier version spooled
        # are plain.
        body = gzip.compress(payload, mtime=0)
        try:
            response = self._session.post(
                self.endpoint, data=body, timeout=self.timeout_seconds
            )
        except requests.RequestException:
            return "retry"
        code = response.status_code
        if 200 <= code < 300:
            return "ok"
        if code in (408, 429) or code >= 500:
            return "retry"
        logger.warning(
            "OTLP %s: collector rejected a request with HTTP %s; dropping it",
            self.signal,
            code,
        )
        return "drop"

    def _go_offline(self) -> None:
        if not self._offline:
            self._offline = True
            logger.warning(
                "OTLP %s: %s unreachable; spooling to %s",
                self.signal,
                self.endpoint,
                self.spool.directory,
            )

    def _drain_loop(self) -> None:
        backoff = MIN_BACKOFF_SECONDS
        while not self._stop.is_set():
            item = self.spool.oldest()
            if item is None:
                if self._offline:
                    self._offline = False
                    logger.info(
                        "OTLP %s: back online; sent %d spooled requests",
                        self.signal,
                        self.sent_from_spool,
                    )
                    self.sent_from_spool = 0
                self._wake.wait()
                self._wake.clear()
                continue
            path, payload = item
            outcome = self._post(payload)
            if outcome == "retry":
                self._go_offline()
                self._stop.wait(backoff)
                backoff = min(backoff * 2, MAX_BACKOFF_SECONDS)
                continue
            backoff = MIN_BACKOFF_SECONDS
            self.spool.remove(path)
            if outcome == "ok":
                self.sent_from_spool += 1
