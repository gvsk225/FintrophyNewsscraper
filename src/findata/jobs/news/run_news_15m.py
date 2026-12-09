"""
Standalone 15-minute News Scraper & MotherDuck Sync runner (zero Prefect).
Designed for low-memory (1 GB RAM) servers triggered via systemd timer or cron.
"""

import logging
import os
import sys

# Ensure DuckDB stays within 1 GB instance memory budget
os.environ.setdefault("DUCKDB_MEMORY_LIMIT", "256MB")
os.environ.setdefault("DUCKDB_THREADS", "1")

from findata.jobs.news.service import NewsService

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("fintropy.news.runner")


def main() -> int:
    svc = NewsService()

    log.info("Starting 15m news scrape cycle...")
    scrape_res = svc.run_scrape_cycle(send_alerts=True)
    log.info("Scrape complete: %s", scrape_res)

    log.info("Starting MotherDuck sync...")
    md_res = svc.sync_to_motherduck()
    log.info("MotherDuck sync result: %s", md_res)

    if isinstance(md_res, dict) and md_res.get("status") == "error":
        log.error("MotherDuck sync failed: %s", md_res.get("error"))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
