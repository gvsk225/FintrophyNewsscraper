"""
src/findata/jobs/news/news_flow.py
==================================
Prefect flows for Financial News Ingestion & MotherDuck Cloud Sync.
1. `fintropy_news_scrape_flow`: Runs every 15 minutes (scrapes + immediately syncs to MotherDuck DB).
2. `fintropy_news_motherduck_sync_flow`: Manual / standalone MotherDuck sync fallback.
"""

from prefect import flow, task
from findata.jobs.news.service import NewsService


@task(name="scrape_news_15m_task", retries=2, retry_delay_seconds=30)
def scrape_news_task(send_alerts: bool = True) -> dict:
    svc = NewsService()
    return svc.run_scrape_cycle(send_alerts=send_alerts)


@task(name="sync_motherduck_15m_task", retries=3, retry_delay_seconds=30)
def sync_motherduck_task() -> dict:
    svc = NewsService()
    result = svc.sync_to_motherduck()
    if result.get("status") == "error":
        raise RuntimeError(result.get("error"))
    return result


def run_news_cycle(send_alerts: bool = True, sync_motherduck: bool = True) -> dict:
    """Collect news and optionally publish it to MotherDuck."""
    scrape_res = scrape_news_task(send_alerts=send_alerts)
    md_res = sync_motherduck_task() if sync_motherduck else {"status": "skipped"}
    return {"scrape": scrape_res, "motherduck_sync": md_res}


fintropy_news_scrape_flow = flow(name="fintropy-news-master-15m")(run_news_cycle)


@flow(name="fintropy-news-motherduck-daily-sync")
def fintropy_news_motherduck_sync_flow() -> dict:
    """Standalone MotherDuck sync & retention pruning flow."""
    return sync_motherduck_task()


if __name__ == "__main__":
    fintropy_news_scrape_flow()
