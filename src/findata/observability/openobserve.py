"""
src/findata/observability/openobserve.py
========================================
Dedicated OpenObserve (O2) and OpenTelemetry (OTel) Log Streaming Handler.

Isolated from standard local logging.
Streams JSON logs asynchronously over HTTP directly into OpenObserve streams
(`http://localhost:5080/api/{org}/{stream}/_json`), completely eliminating disk storage.
"""

from __future__ import annotations

import base64
import json
import logging
import queue
import threading
import urllib.request
from typing import Any


class OpenObserveHandler(logging.Handler):
    """
    Non-blocking, buffered HTTP log shipper for OpenObserve (O2) / OTel.
    
    Streams structured JSON logs to OpenObserve ingestion endpoint:
      POST {endpoint}
      Headers:
        Content-Type: application/json
        Authorization: Basic {base64(user:password)}
    """
    def __init__(
        self,
        endpoint: str,
        user: str = "",
        password: str = "",
        min_level: str = "INFO",
        batch_size: int = 50,
        flush_interval_s: float = 2.0,
    ):
        super().__init__()
        self.endpoint = self._resolve_endpoint(endpoint)
        self.min_level_num = getattr(logging, min_level.upper(), logging.INFO)
        self.setLevel(self.min_level_num)
        self.batch_size = batch_size
        self.flush_interval_s = flush_interval_s

        if user and password:
            cred = base64.b64encode(f"{user}:{password}".encode("utf-8")).decode("utf-8")
            self._auth_header = f"Basic {cred}"
        else:
            self._auth_header = ""

        self._queue: queue.Queue = queue.Queue(maxsize=10000)
        self._stop_event = threading.Event()
        self._worker_thread = threading.Thread(
            target=self._worker_loop,
            daemon=True,
            name="OpenObserveShipperWorker",
        )
        self._worker_thread.start()

        import atexit
        atexit.register(self.flush)

    @staticmethod
    def _resolve_endpoint(url: str) -> str:
        """Adapts localhost:5080 to openobserve:5080 when running inside container network, and vice-versa."""
        import socket
        if "localhost" in url or "127.0.0.1" in url:
            try:
                socket.gethostbyname("openobserve")
                return url.replace("localhost", "openobserve").replace("127.0.0.1", "openobserve")
            except Exception:
                pass
        elif "openobserve" in url:
            try:
                socket.gethostbyname("openobserve")
            except Exception:
                return url.replace("openobserve", "localhost")
        return url

    def emit(self, record: logging.LogRecord) -> None:
        """Enqueues formatted log records without blocking pipeline execution."""
        if record.levelno < self.min_level_num:
            return
        try:
            msg = self.format(record)
            try:
                payload = json.loads(msg)
            except Exception:
                payload = {
                    "level": record.levelname.lower(),
                    "logger": record.name,
                    "message": record.getMessage(),
                    "timestamp": record.created,
                }
            if isinstance(payload, dict):
                if "event" in payload and "message" not in payload:
                    payload["message"] = str(payload["event"])
                if "level" in payload:
                    payload["level"] = str(payload["level"]).lower()
            self._queue.put_nowait(payload)
        except Exception:
            self.handleError(record)

    def flush(self) -> None:
        """Flushes all queued logs synchronously before exit or when requested."""
        buffer: list[dict[str, Any]] = []
        while not self._queue.empty():
            try:
                buffer.append(self._queue.get_nowait())
            except queue.Empty:
                break
        if buffer:
            self._send_batch(buffer)

    def _worker_loop(self) -> None:
        """Flushes batches of logs to OpenObserve periodically."""
        buffer: list[dict[str, Any]] = []

        while not self._stop_event.is_set():
            try:
                item = self._queue.get(timeout=self.flush_interval_s)
                buffer.append(item)
                while len(buffer) < self.batch_size:
                    try:
                        buffer.append(self._queue.get_nowait())
                    except queue.Empty:
                        break
            except queue.Empty:
                pass

            if buffer:
                self._send_batch(buffer)
                buffer.clear()

        # Drain queue on shutdown
        while not self._queue.empty():
            try:
                buffer.append(self._queue.get_nowait())
            except queue.Empty:
                break
        if buffer:
            self._send_batch(buffer)

    def _send_batch(self, batch: list[dict[str, Any]]) -> None:
        """Sends JSON batch over HTTP."""
        try:
            data = json.dumps(batch).encode("utf-8")
            req = urllib.request.Request(self.endpoint, data=data, method="POST")
            req.add_header("Content-Type", "application/json")
            if self._auth_header:
                req.add_header("Authorization", self._auth_header)

            with urllib.request.urlopen(req, timeout=8):
                pass
        except Exception:
            # Prevent logging network failures from interrupting data pipelines
            pass

    def close(self) -> None:
        """Stops background shipping worker on shutdown."""
        self.flush()
        self._stop_event.set()
        super().close()


def create_openobserve_handler(
    endpoint: str,
    user: str = "",
    password: str = "",
    min_level: str = "INFO",
) -> OpenObserveHandler:
    """Factory function to build a configured OpenObserve handler."""
    return OpenObserveHandler(
        endpoint=endpoint,
        user=user,
        password=password,
        min_level=min_level,
    )

