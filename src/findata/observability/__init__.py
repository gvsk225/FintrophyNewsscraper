"""
findata.observability
=====================
Observability package providing structured logging, OpenObserve (O2) log streaming,
local disk buffering with 7-day auto-retention, and custom operational metrics reporting.
"""

from findata.observability.logging import configure_logging, get_logger, purge_old_logs
from findata.observability.metrics import MetricsCollector, get_metrics, purge_old_metrics
from findata.observability.openobserve import OpenObserveHandler, create_openobserve_handler

__all__ = [
    "configure_logging",
    "get_logger",
    "purge_old_logs",
    "MetricsCollector",
    "get_metrics",
    "purge_old_metrics",
    "OpenObserveHandler",
    "create_openobserve_handler",
]
