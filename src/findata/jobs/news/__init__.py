"""
src/findata/jobs/news/__init__.py
================================
News and Corporate Disclosures Ingestion Engine for FinTropy.
- Scrapes NSE corporate announcements & financial RSS feeds every 15 minutes.
- Deduplicates into local DuckDB (`data/news/news.duckdb`).
- Dispatches Telegram alerts for major corporate actions.
- Syncs to MotherDuck nightly and prunes data to respect the 10 GB storage limit.
"""

from findata.jobs.news.service import NewsService

__all__ = ["NewsService"]
