"""
src/findata/observability/logging.py
====================================
Standard Structured Logging & Disk Retention Management for findata-platform.

Features:
  1. Secret Redaction: Automatically masks passwords, tokens, cookies, and keys.
  2. Structlog Integration: Context-bound execution variables (run_id, job_id, trade_date).
  3. Console Formatting: Colorized in dev, JSON in production.
  4. Local Disk Retention & Automatic Deletion:
     Rotates daily and automatically purges old logs beyond `log_retention_days`
     to prevent local disk bloat.
  5. Pluggable OpenObserve:
     If enabled in `Config.observability.openobserve_enabled`, dynamically attaches
     the dedicated `OpenObserveHandler` from `findata.observability.openobserve`.
"""

from __future__ import annotations

import logging
import logging.handlers
import re
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import structlog
from findata.config.settings import get_config

# Regex to detect and mask secrets in log dictionaries
_SECRET_KEYS = re.compile(r"(token|password|secret|api_key|authorization|cookie)", re.I)


def _redact(_, __, event_dict: dict[str, Any]) -> dict[str, Any]:
    """Scans and masks sensitive credentials in log payloads."""
    for k in list(event_dict):
        if _SECRET_KEYS.search(k):
            event_dict[k] = "***"
    return event_dict


def purge_old_logs(log_dir: Path, retention_days: int) -> int:
    """
    Enforces automatic deletion of local log files older than `retention_days`.
    Fully compatible with both Windows (NTFS) and Linux (POSIX).
    
    Prevents machine disk from filling up with accumulated scraping logs.
    """
    if not log_dir or not log_dir.exists() or retention_days <= 0:
        return 0

    deleted_count = 0
    cutoff_time = time.time() - (retention_days * 86400)

    try:
        # Matches rotated jsonl, log, and date-suffixed log files across Windows and Linux
        patterns = ["findata*.jsonl*", "*.log*", "prefect*.log*"]
        candidate_files = []
        for pat in patterns:
            candidate_files.extend(log_dir.glob(pat))

        for file in candidate_files:
            if file.is_file():
                try:
                    if file.stat().st_mtime < cutoff_time:
                        file.unlink(missing_ok=True)
                        deleted_count += 1
                except (PermissionError, OSError):
                    # On Windows, actively written/open log files are locked by the OS;
                    # skip currently locked files and proceed deleting all closed historical files
                    pass
    except Exception:
        pass

    return deleted_count


def configure_logging(
    env: str | None = None,
    log_level: str | None = None,
    log_dir: Path | None = None,
    retention_days: int | None = None,
) -> None:
    """
    Initializes global structlog and standard logging formatters.
    Pulls settings from centralized `get_config().observability`.
    """
    cfg = get_config().observability
    effective_env = env or cfg.env
    effective_level = log_level or cfg.log_level
    effective_log_dir = log_dir if log_dir is not None else cfg.log_dir
    effective_retention = retention_days if retention_days is not None else cfg.log_retention_days

    shared = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        _redact,
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]
    renderer = (
        structlog.processors.JSONRenderer()
        if effective_env != "dev"
        else structlog.dev.ConsoleRenderer()
    )

    structlog.configure(
        processors=[*shared, structlog.stdlib.ProcessorFormatter.wrap_for_formatter],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )
    fmt = structlog.stdlib.ProcessorFormatter(foreign_pre_chain=shared, processor=renderer)
    json_fmt = structlog.stdlib.ProcessorFormatter(foreign_pre_chain=shared, processor=structlog.processors.JSONRenderer())

    root = logging.getLogger()
    root.handlers.clear()

    # 1. Console Handler
    console = logging.StreamHandler()
    console.setFormatter(fmt)
    root.addHandler(console)

    # 2. Local File Handler with Automatic Daily Rotation & Retention
    # Can be disabled via LOG_TO_FILE=false if OpenObserve handles all logs
    if cfg.log_to_file and effective_log_dir:
        effective_log_dir.mkdir(parents=True, exist_ok=True)
        # Automatic prune of old logs on startup
        purge_old_logs(effective_log_dir, effective_retention)

        fh = logging.handlers.TimedRotatingFileHandler(
            effective_log_dir / "findata.jsonl",
            when="midnight",
            backupCount=effective_retention,  # Automatically keeps only N days of history
            encoding="utf-8",
        )
        fh.setFormatter(json_fmt)
        root.addHandler(fh)

    # 3. Dedicated OpenObserve Handler (Pluggable via config toggle)
    if cfg.openobserve_enabled and cfg.openobserve_endpoint:
        try:
            from findata.observability.openobserve import create_openobserve_handler
            o2_handler = create_openobserve_handler(
                endpoint=cfg.openobserve_endpoint,
                user=cfg.openobserve_user,
                password=cfg.openobserve_password,
                min_level=cfg.openobserve_min_level,
            )
            o2_handler.setFormatter(json_fmt)
            root.addHandler(o2_handler)
        except Exception as e:
            root.warning(f"Failed to initialize OpenObserve log streamer: {e}")

    root.setLevel(effective_level)
    for noisy in ("httpx", "httpcore", "urllib3"):
        logging.getLogger(noisy).setLevel("WARNING")


def get_logger(name: str = "findata"):
    """Returns a structured logger with bound context."""
    return structlog.get_logger(name)


@contextmanager
def bind_run(**ctx):
    """Context manager to bind run_id, job_id, trade_date to logging context."""
    tokens = structlog.contextvars.bind_contextvars(**ctx)
    try:
        yield
    finally:
        structlog.contextvars.reset_contextvars(**tokens)


# Automatically initialize default console + OpenObserve logging on import
try:
    configure_logging()
except Exception:
    pass
