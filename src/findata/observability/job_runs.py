"""Record completed job runs and deliver their configured events."""

from findata.config.settings import get_config
from findata.core.job import JobResult
from findata.notify.base import Event
from findata.notify.router import get_router
from findata.observability.logging import get_logger

log = get_logger("findata.observability.job_runs")


def publish_job_run(result: JobResult, events: list[Event]) -> None:
    try:
        from findata.observability.metrics import get_metrics

        get_metrics().record_job_run(
            job_id=result.job_id,
            status=result.status,
            duration_sec=result.duration_sec,
            rows=result.rows_written,
            trade_date=str(result.trade_date),
            attempt=result.detail.get("attempts", 0),
            error=result.error,
        )
    except Exception:
        log.exception("job.metrics_failed", run_id=result.run_id)

    if events:
        try:
            get_router().dispatch(events, get_config().notify.notify_rules)
        except Exception:
            log.exception("job.notification_failed", run_id=result.run_id)
