"""Render pipeline reports, publish metrics and record run history."""

from datetime import date, datetime, timezone
from typing import Any

from findata.notify.base import Event, EventType
from findata.notify.router import get_router
from findata.observability.logging import get_logger

log = get_logger("findata.observability.pipeline_reports")


def send_pipeline_report(
    pipeline_name: str,
    trade_date: str,
    results: list[dict[str, Any]],
    total_elapsed: float,
    extra_summary: str | None = None,
):
    """
    Dispatches a single, consolidated report to Telegram and Email with granular segment breakdowns.
    Includes operating system and hostname platform indicators.
    """
    import platform
    import socket

    host_name = socket.gethostname()
    sys_name = platform.system()
    platform_info = f"{sys_name} ({host_name})"

    all_success = all(r.get("status") in ("success", "skipped") for r in results)
    badge = "✅" if all_success else "❌"
    
    # 1. Compute granular HTML breakdown metrics for each component
    all_companies_summary = []
    all_period_csv_rows = []

    for r in results:
        job_id = r.get("job_id", "")
        status = r.get("status", "unknown")
        rows = r.get("rows_written", 0)
        detail = r.get("detail", {})

        if "companies_summary" in detail:
            all_companies_summary.extend(detail["companies_summary"])
        if "period_csv_rows" in detail:
            all_period_csv_rows.extend(detail["period_csv_rows"])

        breakdown_html = "-"
        files_html = "-"

        if status == "skipped":
            breakdown_html = f"<i>{detail.get('reason') or r.get('info', 'Skipped')}</i>"
        elif job_id == "nse.security_master":
            segs = detail.get("segments", {})
            chgs = detail.get("changes", {})
            parts = []
            if segs:
                parts.append(f"<b>Equity:</b> {segs.get('equity', 0):,} &bull; <b>SME:</b> {segs.get('sme', 0):,} &bull; <b>ETF:</b> {segs.get('etf', 0):,} &bull; <b>Permitted:</b> {segs.get('permitted', 0):,}")
            if chgs:
                parts.append(f"<span style='color: #666;'>Changes: {chgs.get('symbol_changes', 0)} symbol, {chgs.get('name_changes', 0)} name &bull; <b>{chgs.get('company_links', 0):,}</b> companies linked</span>")
            breakdown_html = "<br/>".join(parts) if parts else "-"
            if detail.get("files"):
                files_html = "<br/>".join(f"<code style='font-size:11px;'>{f}</code>" for f in detail["files"][:4])
        elif job_id == "nse.equity.eod":
            bhav = detail.get("bhavcopy_rows", rows)
            mto = detail.get("mto_rows", 0)
            volt = detail.get("cmvolt_rows", 0)
            breakdown_html = f"<b>Bhavcopy:</b> {bhav:,} rows<br/><b>Deliverables (MTO):</b> {mto:,} rows<br/><b>Volatility (CMVOLT):</b> {volt:,} rows"
            if detail.get("files"):
                files_html = "<br/>".join(f"<code style='font-size:11px;'>{f}</code>" for f in detail["files"])
        elif job_id == "nse.derivatives.eod":
            segs = detail.get("segments", {})
            if segs:
                breakdown_html = " &bull; ".join(f"<b>{k}:</b> {v:,}" for k, v in segs.items() if v > 0)
            if detail.get("files"):
                files_html = "<br/>".join(f"<code style='font-size:11px;'>{f}</code>" for f in detail["files"][:3])
        elif job_id == "nse.index_prices":
            breakdown_html = f"<b>{rows:,}</b> benchmark & sectoral indices (OHLC, PE, PB, Yield)"
            if detail.get("source_file"):
                files_html = f"<code style='font-size:11px;'>{detail['source_file']}</code>"
        elif job_id == "bse.security_master":
            segs = detail.get("segments", {})
            chgs = detail.get("changes", {})
            parts = []
            if segs:
                parts.append(
                    f"<b>Active:</b> {segs.get('total_active', rows):,} &bull; "
                    f"<b>Group A:</b> {segs.get('group_a', 0):,} &bull; <b>Group B:</b> {segs.get('group_b', 0):,} &bull; "
                    f"<b>Group T:</b> {segs.get('group_t', 0):,} &bull; <b>Group Z:</b> {segs.get('group_z', 0):,} &bull; "
                    f"<b>SME:</b> {segs.get('sme', 0):,}"
                )
            if chgs:
                parts.append(
                    f"<span style='color: #666;'>Dual-listed linked: <b>{chgs.get('dual_listed_updated', 0):,}</b> &bull; "
                    f"BSE-only new: <b>{chgs.get('bse_only_inserted', 0):,}</b> &bull; "
                    f"Reactivated: {chgs.get('reactivated', 0):,}</span>"
                )
            breakdown_html = "<br/>".join(parts) if parts else f"<b>{rows:,}</b> active BSE securities"
            if detail.get("files"):
                files_html = "<br/>".join(f"<code style='font-size:11px;'>{f}</code>" for f in detail["files"][:3])
        elif job_id == "bse.equity.eod":
            bhav = detail.get("bhavcopy_rows", rows)
            dates_loaded = detail.get("dates_loaded", [])
            dates_skipped = detail.get("dates_skipped", [])
            parts = [f"<b>BSE Bhavcopy:</b> {bhav:,} standardized equity securities"]
            if dates_loaded:
                parts.append(f"<span style='color: #2e7d32;'>Loaded: {', '.join(dates_loaded)}</span>")
            if dates_skipped:
                parts.append(f"<span style='color: #666;'>1-Week Lookback Up-to-date: {', '.join(dates_skipped)}</span>")
            breakdown_html = "<br/>".join(parts)
            if detail.get("files"):
                files_html = "<br/>".join(f"<code style='font-size:11px;'>{f}</code>" for f in detail["files"][:3])
        elif job_id == "bse.corporate_actions":
            resolved = detail.get("resolved", 0)
            breakdown_html = f"<b>Corporate Actions:</b> {rows:,} inserted &bull; <b>{resolved:,}</b> resolved against security master"
            if detail.get("files"):
                files_html = "<br/>".join(f"<code style='font-size:11px;'>{f}</code>" for f in detail["files"][:2])
        elif job_id == "market.institutional_flow_daily":
            breakdown_html = f"<b>Institutional Flow:</b> {rows:,} FII/DII net flow records synced"
        elif job_id == "market.bulk_block_deals":
            breakdown_html = f"<b>Bulk & Block Deals:</b> {rows:,} deals synced"
        elif job_id == "market.short_selling_daily":
            breakdown_html = f"<b>Short Selling:</b> {rows:,} short positions synced"
        elif job_id == "market.fpi_sector_allocation_fortnightly":
            breakdown_html = f"<b>FPI Sector Allocation:</b> {rows:,} fortnightly records synced"
        elif job_id in ("fund.financials.unified", "fundamentals.unified", "fund.yahoo.statements", "fund.screener.financials"):
            y_cnt = detail.get("yahoo_success", detail.get("success", 0))
            s_cnt = detail.get("screener_success", 0)
            nd_cnt = detail.get("no_data", 0)
            tot_proc = detail.get("companies_processed", 0)
            breakdown_html = (
                f"<b>Companies:</b> {tot_proc:,} processed &bull; "
                f"<b>Yahoo:</b> {y_cnt:,} &bull; "
                f"<b>Screener:</b> {s_cnt:,} &bull; "
                f"<span style='color: #666;'>No data: {nd_cnt:,}</span>"
            )
        elif "caddy" in job_id:
            v = detail.get("version", "-")
            u = detail.get("universe_count", rows)
            breakdown_html = f"<b>Caddy Static Store:</b> {u:,} stocks &bull; Version: <code>{v}</code>"
        elif "compaction" in job_id or "backup" in job_id or "catalog_sync" in job_id:
            breakdown_html = f"<b>{r.get('info', '-')}</b>"
        elif r.get("error"):
            breakdown_html = f"<span style='color: red;'>{r['error']}</span>"

        r["breakdown_html"] = breakdown_html
        r["files_html"] = files_html

    # 2. Generate CSV Attachment for Email if available
    custom_attachments = []
    attachment_notice = None
    if all_period_csv_rows:
        import io
        import csv
        csv_out = io.StringIO()
        writer = csv.DictWriter(csv_out, fieldnames=list(all_period_csv_rows[0].keys()))
        writer.writeheader()
        writer.writerows(all_period_csv_rows)
        csv_bytes = csv_out.getvalue().encode("utf-8")
        csv_filename = f"fintropy_fundamentals_{trade_date}.csv"
        custom_attachments.append({
            "filename": csv_filename,
            "content": csv_bytes,
            "maintype": "text",
            "subtype": "csv",
        })
        attachment_notice = {"filename": csv_filename, "rows": len(all_period_csv_rows)}
    elif all_companies_summary:
        import io
        import csv
        csv_out = io.StringIO()
        writer = csv.DictWriter(csv_out, fieldnames=list(all_companies_summary[0].keys()))
        writer.writeheader()
        writer.writerows(all_companies_summary)
        csv_bytes = csv_out.getvalue().encode("utf-8")
        csv_filename = f"fintropy_fundamentals_companies_{trade_date}.csv"
        custom_attachments.append({
            "filename": csv_filename,
            "content": csv_bytes,
            "maintype": "text",
            "subtype": "csv",
        })
        attachment_notice = {"filename": csv_filename, "rows": len(all_companies_summary)}

    # 3. Render Jinja2 Templates (Reusable across all platform pipelines)
    from findata.notify.templating import render_telegram_report, render_email_report

    # Aggregate daily changes across all subflows for Telegram, Email & Audit
    daily_changes = {
        "symbol_changes": 0,
        "name_changes": 0,
        "company_links": 0,
        "dual_listed_updated": 0,
        "bse_only_inserted": 0,
        "reactivated": 0,
        "corporate_actions": 0,
    }
    fundamentals_stats = {
        "companies_processed": 0,
        "yahoo_success": 0,
        "screener_success": 0,
        "no_data": 0,
    }
    for r in results:
        d = r.get("detail") or {}
        if isinstance(d.get("changes"), dict):
            for k in ("symbol_changes", "name_changes", "company_links", "dual_listed_updated", "bse_only_inserted", "reactivated"):
                daily_changes[k] += int(d["changes"].get(k, 0) or 0)
        if "corporate_actions" in str(r.get("job_id", "")).lower():
            daily_changes["corporate_actions"] += int(r.get("rows_written", 0) or 0)
        if "companies_processed" in d or "yahoo_success" in d or "screener_success" in d:
            fundamentals_stats["companies_processed"] += int(d.get("companies_processed", 0) or 0)
            fundamentals_stats["yahoo_success"] += int(d.get("yahoo_success", d.get("success", 0)) or 0)
            fundamentals_stats["screener_success"] += int(d.get("screener_success", 0) or 0)
            fundamentals_stats["no_data"] += int(d.get("no_data", 0) or 0)

    has_daily_changes = any(v > 0 for v in daily_changes.values())
    has_fundamentals = fundamentals_stats["companies_processed"] > 0

    tmpl_context = {
        "pipeline_name": pipeline_name,
        "trade_date": trade_date,
        "results": results,
        "total_elapsed": total_elapsed,
        "platform_info": platform_info,
        "all_success": all_success,
        "badge": badge,
        "companies_summary": all_companies_summary,
        "extra_summary": extra_summary,
        "attachment_notice": attachment_notice,
        "daily_changes": daily_changes if has_daily_changes else None,
        "fundamentals_stats": fundamentals_stats if has_fundamentals else None,
    }

    tg_message = render_telegram_report(tmpl_context)
    html_email = render_email_report(tmpl_context)

    event = Event(
        type=EventType.SUCCESS if all_success else EventType.JOB_FAILED,
        job_id=pipeline_name.lower().replace(" ", "_"),
        trade_date=date.fromisoformat(trade_date) if trade_date else None,
        run_id="master-" + datetime.now(timezone.utc).strftime("%H%M%S"),
        extra={
            "custom_tg": tg_message,
            "custom_html": html_email,
            "custom_subject": f"{badge} {pipeline_name} — {trade_date} ({'SUCCESS' if all_success else 'FAILED'})",
            "custom_attachments": custom_attachments,
        },
    )
    try:
        get_router().dispatch([event], {"SUCCESS": ["telegram", "email"], "JOB_FAILED": ["telegram", "email"]})
    except Exception:
        log.exception("pipeline.notification_failed")


def record_pipeline_run(
    pipeline_name: str, trade_date: str, results: list[dict[str, Any]], total_elapsed: float,
) -> None:
    all_success = all(r.get("status") in ("success", "skipped") for r in results)
    # Stream consolidated pipeline execution metrics to OpenObserve
    try:
        from findata.observability.metrics import get_metrics
        total_rows = sum(r.get("rows_written", 0) for r in results if isinstance(r.get("rows_written"), int))
        get_metrics().record_pipeline_run(
            pipeline_name=pipeline_name,
            status="success" if all_success else "failed",
            duration_sec=total_elapsed,
            jobs_count=len(results),
            total_rows=total_rows,
            trade_date=trade_date,
        )

        # Record fundamentals batch metrics if applicable
        for r in results:
            detail = r.get("detail", {})
            if "companies_processed" in detail or "fundamental" in str(r.get("job_id", "")).lower():
                get_metrics().record_fundamentals_summary(
                    companies_processed=detail.get("companies_processed", 0),
                    yahoo_success=detail.get("yahoo_success", 0),
                    screener_success=detail.get("screener_success", 0),
                    no_data=detail.get("no_data", 0),
                    trade_date=trade_date,
                )
    except Exception as e:
        log.warning(f"Failed to record pipeline metrics to OpenObserve: {e}")

    # Record pipeline run and child subflows to PostgreSQL ledger (pipeline_ops.flow_run_history)
    try:
        from findata.orchestration.flow_tracker import record_pipeline_execution
        record_pipeline_execution(
            pipeline_name=pipeline_name,
            trade_date=trade_date,
            results=results,
            total_elapsed=total_elapsed,
            all_success=all_success,
            flow_type="master",
            frequency="daily",
            triggered_by="scheduler",
        )
    except Exception as e:
        log.warning(f"Failed to record pipeline history to PostgreSQL pipeline_ops: {e}")


def report_pipeline(
    pipeline_name: str,
    trade_date: str,
    results: list[dict[str, Any]],
    total_elapsed: float,
    extra_summary: str | None = None,
) -> None:
    record_pipeline_run(pipeline_name, trade_date, results, total_elapsed)
    try:
        send_pipeline_report(pipeline_name, trade_date, results, total_elapsed, extra_summary)
    except Exception:
        log.exception("pipeline.report_failed", pipeline=pipeline_name)
