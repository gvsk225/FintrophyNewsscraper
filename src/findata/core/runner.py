"""Execute a registered ETL job from Python, the CLI or a scheduler."""

from __future__ import annotations

import time
import uuid
from typing import Any
from datetime import date, datetime, timezone

from findata.common.market_calendar import MarketCalendarService
from findata.core.errors import DataNotYetAvailable, DataQualityError, FatalError, RetryableError, SkipRun
from findata.core.job import Job, JobContext, JobResult
from findata.notify.base import Event, EventType
from findata.observability.job_runs import publish_job_run
from findata.observability.logging import bind_run, get_logger
from findata.storage.store import BronzeRawStore, ParquetTableStore

log = get_logger("findata.runner")
MAX_EXTRACT_ATTEMPTS = 4


def extract_with_retry(job: Job, ctx: JobContext, events: list[Event]) -> Any:
    """Retry source acquisition only. A load can have already committed data."""
    for attempt in range(1, MAX_EXTRACT_ATTEMPTS + 1):
        ctx.detail["attempts"] = attempt
        try:
            return job.extract(ctx)
        except (DataNotYetAvailable, RetryableError) as exc:
            late = isinstance(exc, DataNotYetAvailable)
            if late and not events:
                events.append(Event(EventType.DATA_LATE, ctx.job_id, ctx.trade_date, ctx.run_id, error=str(exc)))
            if attempt == MAX_EXTRACT_ATTEMPTS:
                raise
            delay = 180 if late else 30
            log.warning("job.extract_retry", attempt=attempt, sleep_s=delay, error=str(exc))
            time.sleep(delay)
    raise AssertionError("Extraction retry limit must be positive")


def run_job(
    job_class: type[Job] | str,
    trade_date: date | str | None = None,
    orchestrator: str = "cli",
    force: bool = False,
    params: dict | None = None,
    *,
    notify: bool = True,
) -> JobResult:
    """Run one job and return its committed count, status and diagnostics."""
    if isinstance(job_class, str):
        from findata.core.registry import get_job_class

        job_class = get_job_class(job_class)

    requested = date.fromisoformat(trade_date) if isinstance(trade_date, str) else trade_date
    if getattr(job_class, "trading_day_only", True):
        effective_date = MarketCalendarService().resolve_trade_date(requested)
    else:
        effective_date = requested or MarketCalendarService.today_ist()

    job_id = job_class.id
    run_id = uuid.uuid4().hex[:12]
    result = JobResult(started_at=datetime.now(timezone.utc), job_id=job_id, run_id=run_id, trade_date=effective_date)
    events: list[Event] = []
    options = dict(params or {})
    if force:
        options["skip_if_exists"] = False

    with bind_run(run_id=run_id, job_id=job_id, trade_date=str(effective_date), orchestrator=orchestrator):
        log.info("job.start")
        ctx = JobContext(run_id=run_id, job_id=job_id, trade_date=effective_date, log=log, params=options)
        try:
            ctx.store = ParquetTableStore()
            ctx.raw = BronzeRawStore()
            job = job_class()
            raw = extract_with_retry(job, ctx, events)
            normalized = job.transform(ctx, raw)
            loaded = job.load(ctx, normalized)
            if isinstance(loaded, dict):
                result.rows_written = loaded.get("rows", 0)
            elif isinstance(loaded, int):
                result.rows_written = loaded
            if isinstance(loaded, dict):
                result.detail.update(loaded)
            result.status = "success"
            events.append(Event(EventType.SUCCESS, job_id, effective_date, run_id, extra={"rows": result.rows_written}))
        except SkipRun as exc:
            result.status = "skipped"
            result.detail["reason"] = str(exc)
        except Exception as exc:
            result.status = "failed"
            result.error = str(exc)
            result.rows_written = ctx.detail.get("iceberg_rows_committed", 0)
            log.exception("job.failed")
            events.append(Event(EventType.JOB_FAILED, job_id, effective_date, run_id, error=result.error))
        finally:
            result.detail.update(ctx.detail)
            result.finished_at = datetime.now(timezone.utc)
            log.info("job.end", status=result.status, rows=result.rows_written, duration_sec=result.duration_sec)
            publish_job_run(result, events if notify else [])
    return result
