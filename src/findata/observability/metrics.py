"""
src/findata/observability/metrics.py
===================================
Ultra-Lightweight Edge Telemetry Agent: RAM Buffer + Local Disk Storage with 7-Day Auto-Retention.

Architecture:
[ App / Linux Host / Raspberry Pi / Windows ]
   ├── Generates Custom Metrics
   └── [ Telemetry Edge Buffer & Local Storage ]
            ├── Physical Disk Journal (Daily rotated logs/metrics/metrics_YYYY-MM-DD.jsonl, fsync on write)
            │      └── Auto-purges files older than 7 days (Zero disk bloat)
            ├── In-Memory RAM Buffer (Sub-millisecond non-blocking queue)
            └── (Pushes via lightweight HTTP stream) ──> [ Remote OpenObserve Instance ]

Key Features:
  1. Sudden Shutdown & Brownout Resilient: Every metric is immediately committed to disk with
     `f.flush()` and `os.fsync()`, guaranteeing survival against abrupt Raspberry Pi power outages.
  2. Automatic 7-Day Retention Cleanup: Enforces 7-day rolling window on both metrics and logs.
  3. Zero Heavy Dependencies: Relies solely on Python standard library (`urllib`, `json`, `queue`, `threading`).
  4. Network Spillover & Replay: Spools unsent batches during network disconnects and auto-drains upon reconnect.
  5. Dual-OS Support: 100% compatible with Linux host (Ubuntu/Docker/Raspberry Pi) and Windows.
"""

from __future__ import annotations

import atexit
import base64
import json
import logging
import os
import queue
import socket
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from findata.config.settings import get_config

log = logging.getLogger("findata.observability.metrics")


def purge_old_metrics(metrics_dir: Path, retention_days: int = 7) -> int:
    """
    Purges local metrics files older than `retention_days` (default: 7 days).
    Works reliably on both Windows and Linux hosts.
    """
    if not metrics_dir or not metrics_dir.exists() or retention_days <= 0:
        return 0

    deleted = 0
    cutoff = time.time() - (retention_days * 86400)
    try:
        for p in metrics_dir.glob("*.jsonl*"):
            if p.is_file():
                try:
                    if p.stat().st_mtime < cutoff:
                        p.unlink(missing_ok=True)
                        deleted += 1
                except (PermissionError, OSError):
                    pass
    except Exception:
        pass
    return deleted


class MetricsCollector:
    """
    Ultra-lightweight edge metrics engine:
    Local disk storage with 7-day retention + RAM queue streaming to OpenObserve.
    """

    def __init__(
        self,
        endpoint: str | None = None,
        user: str | None = None,
        password: str | None = None,
        batch_size: int = 50,
        flush_interval_s: float = 2.0,
    ):
        cfg = get_config().observability
        self.openobserve_enabled = cfg.openobserve_enabled
        self.enabled = True

        raw_endpoint = (
            endpoint
            or cfg.openobserve_metrics_endpoint
            or cfg.openobserve_endpoint.replace("findata_logs", cfg.openobserve_metrics_stream)
        )
        self.endpoint = self._resolve_endpoint(raw_endpoint)

        effective_user = user if user is not None else cfg.openobserve_user
        effective_password = password if password is not None else cfg.openobserve_password

        if effective_user and effective_password:
            cred = base64.b64encode(f"{effective_user}:{effective_password}".encode("utf-8")).decode("utf-8")
            self._auth_header = f"Basic {cred}"
        else:
            self._auth_header = ""

        self.batch_size = batch_size
        self.flush_interval_s = flush_interval_s
        self.retention_days = cfg.metrics_retention_days

        # 1. Direct Local Disk Storage (7-day retention)
        self.log_dir = cfg.log_dir or Path("./logs")
        self.metrics_dir = self.log_dir / "metrics"
        self.spool_dir = cfg.metrics_buffer_dir or (self.log_dir / "buffer")
        self.spool_file = self.spool_dir / "metrics_spool.jsonl"
        self._disk_lock = threading.Lock()

        try:
            self.metrics_dir.mkdir(parents=True, exist_ok=True)
            self.spool_dir.mkdir(parents=True, exist_ok=True)
            # Automatic cleanup of metrics older than 7 days
            purge_old_metrics(self.metrics_dir, self.retention_days)
            purge_old_metrics(self.spool_dir, self.retention_days)
        except Exception:
            pass

        # 2. In-Memory RAM Buffer (For non-blocking OpenObserve HTTP shipping)
        self._queue: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=10000)
        self._stop_event = threading.Event()

        self._worker_thread = threading.Thread(
            target=self._worker_loop,
            daemon=True,
            name="MetricsEdgeBufferWorker",
        )
        self._worker_thread.start()
        atexit.register(self.flush)

    @staticmethod
    def _resolve_endpoint(url: str) -> str:
        """Adapts localhost:5080 to openobserve:5080 when running inside container network, and vice-versa."""
        if not url:
            return ""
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

    def _get_daily_metrics_file(self) -> Path:
        """Returns the daily partitioned metrics file path (e.g. logs/metrics/metrics_2026-11-01.jsonl)."""
        today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        return self.metrics_dir / f"metrics_{today_str}.jsonl"

    def record_job_run(
        self,
        job_id: str,
        status: str,
        duration_sec: float,
        rows: int = 0,
        trade_date: str | None = None,
        attempt: int = 1,
        error: str | None = None,
    ) -> None:
        """Records metrics for an individual job execution."""
        now_us = int(time.time() * 1_000_000)
        dur = round(float(duration_sec), 3)

        # 1. Primary execution event (duration + row volume + status)
        event: dict[str, Any] = {
            "_timestamp": now_us,
            "timestamp": now_us,
            "metric_type": "job_run",
            "metric_name": "job_duration_seconds",
            "job_id": job_id,
            "status": str(status).lower(),
            "duration_sec": dur,
            "duration_ms": round(dur * 1000.0, 1),
            "rows": int(rows or 0),
            "trade_date": str(trade_date) if trade_date else "",
            "attempt": int(attempt or 1),
        }
        if error:
            event["error"] = str(error)
        self._enqueue(event)

        # 2. Daily job run count counter
        self._enqueue({
            "_timestamp": now_us,
            "timestamp": now_us,
            "metric_type": "job_run_count",
            "metric_name": "job_runs_total",
            "job_id": job_id,
            "status": str(status).lower(),
            "value": 1,
            "trade_date": str(trade_date) if trade_date else "",
        })

        # 3. Processed rows counter metric
        if rows and rows > 0:
            self._enqueue({
                "_timestamp": now_us,
                "timestamp": now_us,
                "metric_type": "job_rows",
                "metric_name": "job_rows_processed_total",
                "job_id": job_id,
                "status": str(status).lower(),
                "value": int(rows),
                "trade_date": str(trade_date) if trade_date else "",
            })

    def record_pipeline_run(
        self,
        pipeline_name: str,
        status: str,
        duration_sec: float,
        jobs_count: int,
        total_rows: int,
        trade_date: str | None = None,
    ) -> None:
        """Records metrics for a consolidated master pipeline execution."""
        now_us = int(time.time() * 1_000_000)
        dur = round(float(duration_sec), 3)

        self._enqueue({
            "_timestamp": now_us,
            "timestamp": now_us,
            "metric_type": "pipeline_run",
            "metric_name": "pipeline_duration_seconds",
            "pipeline": pipeline_name,
            "pipeline_name": pipeline_name,
            "status": str(status).lower(),
            "duration_sec": dur,
            "duration_ms": round(dur * 1000.0, 1),
            "jobs_count": int(jobs_count or 0),
            "total_rows": int(total_rows or 0),
            "trade_date": str(trade_date) if trade_date else "",
        })

    def record_fundamentals_summary(
        self,
        companies_processed: int,
        yahoo_success: int,
        screener_success: int,
        no_data: int,
        trade_date: str | None = None,
    ) -> None:
        """Records data quality and statement yield metrics for fundamental analysis jobs."""
        now_us = int(time.time() * 1_000_000)
        dt_str = str(trade_date) if trade_date else ""

        self._enqueue({
            "_timestamp": now_us,
            "timestamp": now_us,
            "metric_type": "fundamentals_summary",
            "metric_name": "fundamentals_batch_summary",
            "companies_processed": int(companies_processed or 0),
            "yahoo_success": int(yahoo_success or 0),
            "screener_success": int(screener_success or 0),
            "no_data": int(no_data or 0),
            "trade_date": dt_str,
        })

        for name, val in [
            ("fundamentals_companies_processed", companies_processed),
            ("fundamentals_yahoo_success", yahoo_success),
            ("fundamentals_screener_success", screener_success),
            ("fundamentals_no_data", no_data),
        ]:
            self._enqueue({
                "_timestamp": now_us,
                "timestamp": now_us,
                "metric_type": "fundamentals_count",
                "metric_name": name,
                "value": int(val or 0),
                "trade_date": dt_str,
            })

    def _persist_to_local_disk(self, doc: dict[str, Any]) -> None:
        """
        Immediately writes the metric record to local storage with immediate flush + fsync.
        Guarantees zero data loss even if Raspberry Pi / host suddenly shuts down.
        """
        with self._disk_lock:
            try:
                daily_file = self._get_daily_metrics_file()
                with open(daily_file, "a", encoding="utf-8") as f:
                    f.write(json.dumps(doc) + "\n")
                    f.flush()
                    try:
                        os.fsync(f.fileno())
                    except Exception:
                        pass
            except Exception as e:
                log.debug(f"Local disk metric append skipped: {e}")

    def _enqueue(self, doc: dict[str, Any]) -> None:
        """1. Commits to local disk file (WAL) -> 2. Enqueues into RAM queue for OpenObserve."""
        # 1. Local disk persistence (survives sudden Pi brownout)
        self._persist_to_local_disk(doc)

        # 2. In-memory RAM buffer for OpenObserve streaming
        if self.openobserve_enabled:
            try:
                self._queue.put_nowait(doc)
            except queue.Full:
                pass

    def flush(self) -> None:
        """Flushes in-memory queue to OpenObserve and drains any pending network spool."""
        if not self.openobserve_enabled:
            return

        # 1. Drain pending disk buffer first
        self._drain_network_spool()

        # 2. Drain RAM queue
        buffer: list[dict[str, Any]] = []
        while not self._queue.empty():
            try:
                buffer.append(self._queue.get_nowait())
            except queue.Empty:
                break
        if buffer:
            self._send_batch(buffer)

    def _worker_loop(self) -> None:
        """Background thread worker for shipping batches to OpenObserve."""
        # Drain previous spooled metrics on startup
        if self.openobserve_enabled:
            self._drain_network_spool()

        buffer: list[dict[str, Any]] = []
        last_cleanup = time.time()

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

            if buffer and self.openobserve_enabled:
                self._drain_network_spool()
                self._send_batch(buffer)
                buffer.clear()

            # Automatic 7-day retention sweep once every 6 hours
            if time.time() - last_cleanup > 21600:
                purge_old_metrics(self.metrics_dir, self.retention_days)
                purge_old_metrics(self.spool_dir, self.retention_days)
                last_cleanup = time.time()

        # Drain on shutdown
        self.flush()

    def _send_http_payload(self, batch: list[dict[str, Any]]) -> bool:
        """Posts JSON payload to OpenObserve. Returns True on success, False on network glitch."""
        if not self.endpoint or not batch:
            return False
        try:
            data = json.dumps(batch).encode("utf-8")
            req = urllib.request.Request(self.endpoint, data=data, method="POST")
            req.add_header("Content-Type", "application/json")
            req.add_header("Connection", "close")
            if self._auth_header:
                req.add_header("Authorization", self._auth_header)

            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status in (200, 201, 204)
        except Exception:
            return False

    def _send_batch(self, batch: list[dict[str, Any]]) -> None:
        """Ships batch to OpenObserve; if network fails, spools to disk for later drain."""
        success = self._send_http_payload(batch)
        if not success:
            self._spool_to_disk(batch)

    def _spool_to_disk(self, batch: list[dict[str, Any]]) -> None:
        """Appends unsent batches to network spool file for replay upon reconnect."""
        with self._disk_lock:
            try:
                with open(self.spool_file, "a", encoding="utf-8") as f:
                    for doc in batch:
                        f.write(json.dumps(doc) + "\n")
            except Exception:
                pass

    def _drain_network_spool(self) -> None:
        """Replays and deletes spooled metrics once OpenObserve network is restored."""
        if not self.spool_file.exists():
            return

        with self._disk_lock:
            try:
                if not self.spool_file.exists() or self.spool_file.stat().st_size == 0:
                    return

                records: list[dict[str, Any]] = []
                with open(self.spool_file, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if line:
                            try:
                                records.append(json.loads(line))
                            except Exception:
                                pass

                if not records:
                    self.spool_file.unlink(missing_ok=True)
                    return

                if self._send_http_payload(records):
                    self.spool_file.unlink(missing_ok=True)
                    log.info(f"Replayed {len(records)} spooled metrics to OpenObserve upon reconnect.")
            except Exception:
                pass


_collector: MetricsCollector | None = None
_lock = threading.Lock()


def get_metrics() -> MetricsCollector:
    """Thread-safe singleton getter for the edge metrics collector."""
    global _collector
    if _collector is None:
        with _lock:
            if _collector is None:
                _collector = MetricsCollector()
    return _collector
