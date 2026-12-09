"""
Standalone 24/7 Python scheduler for Fintropy News Scraper & MotherDuck Sync.
- Scrapes every NEWS_SCRAPE_INTERVAL_MIN (default 15m) into SQLite.
- Syncs to MotherDuck every NEWS_MOTHERDUCK_SYNC_INTERVAL_MIN (default 60m).
- Records every run in SQLite `news_ingestion_runs` status table.
- Sends ONE summary alert (Telegram + Email, subject `Fintropy News`) every
  NEWS_SUMMARY_INTERVAL_HOURS (default 3h) instead of noisy per-article alerts.
"""

import argparse
from email.message import EmailMessage
import logging
import os
import signal
import smtplib
import sys
import time

import schedule

os.environ.setdefault("DUCKDB_MEMORY_LIMIT", "256MB")
os.environ.setdefault("DUCKDB_THREADS", "1")

from dotenv import load_dotenv
load_dotenv()

from findata.jobs.news.schema import get_sqlite_connection, init_sqlite_db
from findata.jobs.news.service import NewsService
from findata.notify.telegram import TelegramNotifier

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("fintropy.news.scheduler")

_RUNNING = True
_CYCLE_COUNT = 0


def _handle_signal(signum, _frame):
    global _RUNNING
    log.info("Received signal %s, shutting down gracefully...", signum)
    _RUNNING = False


def _send_email_summary(subject: str, body: str) -> None:
    host = os.getenv("SMTP_HOST", "").strip()
    port = int(os.getenv("SMTP_PORT", "587"))
    user = os.getenv("SMTP_USER", "").strip()
    password = os.getenv("SMTP_PASSWORD", "").strip()
    mail_from = os.getenv("SMTP_MAIL_FROM", user).strip()
    mail_to = os.getenv("FUNDAMENTALS_NOTIFY_EMAIL", "").strip()
    if not (host and user and password and mail_to):
        log.warning("Email summary skipped: SMTP/recipient env vars not fully configured")
        return

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = mail_from
    msg["To"] = mail_to
    msg.set_content(body)

    use_ssl = os.getenv("SMTP_SSL", "false").lower() == "true"
    use_starttls = os.getenv("SMTP_STARTTLS", "true").lower() == "true"
    if use_ssl:
        with smtplib.SMTP_SSL(host, port, timeout=15) as srv:
            srv.login(user, password)
            srv.send_message(msg)
    else:
        with smtplib.SMTP(host, port, timeout=15) as srv:
            if use_starttls:
                srv.starttls()
            srv.login(user, password)
            srv.send_message(msg)
    log.info("Email summary sent to %s", mail_to)


def _record_run(svc: NewsService, candidates: int, new_inserted: int, md_synced: int, md_total: int, md_size: str, status: str, error: str = "") -> None:
    init_sqlite_db(svc.db_path)
    with get_sqlite_connection(svc.db_path) as con:
        con.execute(
            """
            INSERT INTO news_ingestion_runs
                (candidates, new_inserted, md_synced, md_total, md_size, status, error, summary_sent)
            VALUES (?, ?, ?, ?, ?, ?, ?, 0)
            """,
            (candidates, new_inserted, md_synced, md_total, md_size, status, error[:500]),
        )
        con.commit()


def send_summary_alert(force: bool = False) -> None:
    svc = NewsService()
    init_sqlite_db(svc.db_path)
    hours = int(os.getenv("NEWS_SUMMARY_INTERVAL_HOURS", "3"))
    subject = os.getenv("NEWS_ALERT_SUBJECT", "Fintropy News").strip() or "Fintropy News"

    with get_sqlite_connection(svc.db_path) as con:
        rows = con.execute(
            "SELECT id, run_at, candidates, new_inserted, md_synced, md_total, md_size, status, error "
            "FROM news_ingestion_runs WHERE summary_sent = 0 ORDER BY id ASC"
        ).fetchall()
        if not rows and not force:
            return

        total_runs = len(rows)
        ok_runs = sum(1 for r in rows if r["status"] == "success")
        fail_runs = total_runs - ok_runs
        total_cand = sum(r["candidates"] or 0 for r in rows)
        total_new = sum(r["new_inserted"] or 0 for r in rows)
        total_md_synced = sum(r["md_synced"] or 0 for r in rows)

        latest_md_total = next((r["md_total"] for r in reversed(rows) if (r["md_total"] or 0) > 0), 0)
        latest_md_size = next((r["md_size"] for r in reversed(rows) if r["md_size"]), "N/A")
        sqlite_total = con.execute("SELECT COUNT(*) FROM news_articles").fetchone()[0]
        unsynced = con.execute("SELECT COUNT(*) FROM news_articles WHERE synced_to_cloud = 0").fetchone()[0]

    tg_body = (
        f"<b>{subject} — {hours}h Ingestion Summary</b>\n\n"
        f"<b>Runs:</b> {total_runs} total ({ok_runs} ok, {fail_runs} failed)\n"
        f"<b>Scraped Candidates:</b> {total_cand:,}\n"
        f"<b>Inserted (SQLite):</b> +{total_new:,} (Total: {sqlite_total:,}, Unsynced: {unsynced:,})\n"
        f"<b>Pushed to DuckDB:</b> +{total_md_synced:,}\n"
        f"<b>DuckDB Total:</b> {latest_md_total:,} | <b>DB Size:</b> {latest_md_size}\n"
        f"<b>Retention:</b> 90 days"
    )
    email_body = (
        f"{subject} — {hours}h Ingestion Summary\n"
        f"========================================\n"
        f"Runs:               {total_runs} total ({ok_runs} ok, {fail_runs} failed)\n"
        f"Scraped Candidates: {total_cand:,}\n"
        f"Inserted (SQLite):  +{total_new:,} (Total: {sqlite_total:,}, Unsynced: {unsynced:,})\n"
        f"Pushed to DuckDB:   +{total_md_synced:,}\n"
        f"DuckDB Total:       {latest_md_total:,}\n"
        f"DuckDB Size:        {latest_md_size}\n"
        f"Retention:          90 days\n"
    )

    tg_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    tg_chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if tg_token and tg_chat:
        try:
            TelegramNotifier(tg_token, tg_chat).send(subject, tg_body)
            log.info("Telegram summary sent.")
        except Exception as exc:
            log.error("Telegram summary failed: %s", exc)

    try:
        _send_email_summary(subject, email_body)
    except Exception as exc:
        log.error("Email summary failed: %s", exc)

    if rows:
        ids = [r["id"] for r in rows]
        with get_sqlite_connection(svc.db_path) as con:
            placeholders = ",".join(["?"] * len(ids))
            con.execute(f"UPDATE news_ingestion_runs SET summary_sent = 1 WHERE id IN ({placeholders})", ids)
            con.commit()


def run_cycle(force_md_sync: bool = False) -> None:
    global _CYCLE_COUNT
    _CYCLE_COUNT += 1
    svc = NewsService()
    per_article_alerts = os.getenv("NEWS_PER_ARTICLE_ALERTS", "false").lower() == "true"
    scrape_min = max(1, int(os.getenv("NEWS_SCRAPE_INTERVAL_MIN", "15")))
    md_sync_min = max(scrape_min, int(os.getenv("NEWS_MOTHERDUCK_SYNC_INTERVAL_MIN", "60")))
    sync_every_n = max(1, round(md_sync_min / scrape_min))

    candidates = 0
    new_inserted = 0
    md_synced = 0
    md_total = 0
    md_size = ""
    status = "success"
    err_msg = ""

    try:
        log.info("Starting news scrape cycle #%d...", _CYCLE_COUNT)
        scrape_res = svc.run_scrape_cycle(send_alerts=per_article_alerts)
        candidates = int(scrape_res.get("total_candidates", 0) or 0)
        new_inserted = int(scrape_res.get("new_inserted", 0) or 0)
        log.info("Scrape complete: candidates=%d new=%d", candidates, new_inserted)

        if force_md_sync or (_CYCLE_COUNT % sync_every_n == 0) or _CYCLE_COUNT == 1:
            log.info("Starting MotherDuck sync...")
            md_res = svc.sync_to_motherduck()
            log.info("MotherDuck sync result: %s", md_res)
            if md_res.get("status") == "success":
                md_synced = int(md_res.get("synced_count", 0) or 0)
                md_total = int(md_res.get("total_in_motherduck", 0) or 0)
                md_size = str(md_res.get("database_size", "") or "")
            elif md_res.get("status") == "error":
                status = "partial"
                err_msg = str(md_res.get("error", ""))
    except Exception as exc:
        status = "failed"
        err_msg = str(exc)
        log.exception("News cycle encountered an error")
    finally:
        try:
            _record_run(svc, candidates, new_inserted, md_synced, md_total, md_size, status, err_msg)
        except Exception:
            log.exception("Failed to record run in news_ingestion_runs")


def main() -> int:
    parser = argparse.ArgumentParser(description="Fintropy 24/7 News Scraper")
    parser.add_argument("--once", action="store_true", help="Run one cycle and exit")
    parser.add_argument("--summary-now", action="store_true", help="Send summary alert immediately and exit")
    parser.add_argument("--interval-min", type=int, default=int(os.getenv("NEWS_SCRAPE_INTERVAL_MIN", "15")))
    args = parser.parse_args()

    if args.summary_now:
        send_summary_alert(force=True)
        return 0

    if args.once:
        run_cycle(force_md_sync=True)
        return 0

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    summary_hours = max(1, int(os.getenv("NEWS_SUMMARY_INTERVAL_HOURS", "3")))
    log.info(
        "Starting 24/7 news scheduler (scrape=%dm, summary=%dh, subject=%s)...",
        args.interval_min,
        summary_hours,
        os.getenv("NEWS_ALERT_SUBJECT", "Fintropy News"),
    )
    run_cycle(force_md_sync=True)
    schedule.every(args.interval_min).minutes.do(run_cycle)
    schedule.every(summary_hours).hours.do(send_summary_alert)

    while _RUNNING:
        schedule.run_pending()
        time.sleep(5)

    return 0


if __name__ == "__main__":
    sys.exit(main())
