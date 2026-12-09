"""
src/findata/jobs/news/schema.py
===============================
Unified Table Schemas, Indices, and Retention Policies for the News Engine.
- Local Storage: SQLite (fintropy_news.db) with WAL mode for zero lockups and mobile alignment.
- Cloud Warehouse: MotherDuck (news_articles) with hourly lightweight batch sync and 7-day retention.
"""

import hashlib
import sqlite3
from pathlib import Path
from typing import Any
import duckdb

# ── 1. Local SQLite Schema (fintropy_news.db) ───────────────────────────
CREATE_SQLITE_NEWS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS news_articles (
    id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    headline TEXT NOT NULL,
    summary TEXT,
    url TEXT NOT NULL,
    source TEXT NOT NULL,
    published_at TEXT NOT NULL,
    sentiment TEXT DEFAULT 'neutral',
    category TEXT DEFAULT 'general',
    is_important INTEGER DEFAULT 0,
    impact_rating TEXT DEFAULT 'medium',
    synced_to_cloud INTEGER DEFAULT 0,
    created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
"""

CREATE_SQLITE_NEWS_INDEXES_SQL = """
CREATE INDEX IF NOT EXISTS idx_news_symbol_pub ON news_articles (symbol, published_at DESC);
CREATE INDEX IF NOT EXISTS idx_news_pub_at ON news_articles (published_at DESC);
CREATE INDEX IF NOT EXISTS idx_news_important ON news_articles (is_important, published_at DESC);
CREATE INDEX IF NOT EXISTS idx_news_synced ON news_articles (synced_to_cloud, published_at);
"""

# 3-Month (90-Day) Local Retention Pruning:
PRUNE_SQLITE_7DAYS_SQL = """
DELETE FROM news_articles
WHERE published_at < datetime('now', '-90 days');
"""

CREATE_INGESTION_RUNS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS news_ingestion_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    candidates INTEGER DEFAULT 0,
    new_inserted INTEGER DEFAULT 0,
    md_synced INTEGER DEFAULT 0,
    md_total INTEGER DEFAULT 0,
    md_size TEXT DEFAULT '',
    status TEXT NOT NULL,
    error TEXT DEFAULT '',
    summary_sent INTEGER DEFAULT 0
);
"""


# ── 2. Cloud MotherDuck Schema ───────────────────────────────────────────
CREATE_MOTHERDUCK_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS news_articles (
    id VARCHAR PRIMARY KEY,
    symbol VARCHAR NOT NULL,
    headline VARCHAR NOT NULL,
    summary VARCHAR,
    url VARCHAR NOT NULL,
    source VARCHAR NOT NULL,
    published_at TIMESTAMP NOT NULL,
    sentiment VARCHAR DEFAULT 'neutral',
    category VARCHAR DEFAULT 'general',
    is_important BOOLEAN DEFAULT FALSE,
    impact_rating VARCHAR DEFAULT 'medium',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
"""

CREATE_MOTHERDUCK_INDEXES_SQL = """
CREATE INDEX IF NOT EXISTS idx_news_symbol_pub ON news_articles (symbol, published_at DESC);
CREATE INDEX IF NOT EXISTS idx_news_pub_at ON news_articles (published_at DESC);
CREATE INDEX IF NOT EXISTS idx_news_impact ON news_articles (impact_rating, published_at DESC);
"""

# 3-Month (90-Day) Cloud Retention Pruning:
PRUNE_MOTHERDUCK_7DAYS_SQL = """
DELETE FROM news_articles
WHERE published_at < (CURRENT_TIMESTAMP - INTERVAL 90 DAY);
"""


def generate_article_id(symbol: str, headline: str, url: str) -> str:
    """
    Computes an immutable, deterministic SHA-256 fingerprint for deduplication.
    Ensures identical news from the same or different feed cycle is never inserted twice.
    """
    clean_sym = symbol.strip().upper()
    clean_head = " ".join(headline.strip().lower().split())
    clean_url = url.split("?")[0].strip().lower()
    raw = f"{clean_sym}::{clean_head}::{clean_url}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def get_sqlite_connection(db_path: Path | str) -> sqlite3.Connection:
    """
    Returns an optimized SQLite connection with WAL mode enabled.
    - journal_mode=WAL: Allows concurrent readers without blocking writes.
    - busy_timeout=5000: Auto-retries on lock for up to 5 seconds.
    - synchronous=NORMAL: Safe and 3x faster write performance.
    """
    p = Path(db_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(p), timeout=10.0)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL;")
    con.execute("PRAGMA busy_timeout=5000;")
    con.execute("PRAGMA synchronous=NORMAL;")
    return con


def init_sqlite_db(db_path: Path | str) -> None:
    """
    Initializes the local SQLite database schema and indexes.
    """
    with get_sqlite_connection(db_path) as con:
        con.executescript(CREATE_SQLITE_NEWS_TABLE_SQL)
        con.executescript(CREATE_SQLITE_NEWS_INDEXES_SQL)
        con.executescript(CREATE_INGESTION_RUNS_TABLE_SQL)
        # Ensure column additions if upgrading
        try:
            con.execute("ALTER TABLE news_articles ADD COLUMN synced_to_cloud INTEGER DEFAULT 0;")
        except Exception:
            pass
        try:
            con.execute("ALTER TABLE news_articles ADD COLUMN impact_rating TEXT DEFAULT 'medium';")
        except Exception:
            pass


def init_motherduck_table(con: duckdb.DuckDBPyConnection, database: str = "my_db") -> None:
    """
    Ensures the news_articles table and indexes exist in MotherDuck.
    """
    con.execute(f"USE {database};")
    con.execute(CREATE_MOTHERDUCK_TABLE_SQL)
    con.execute(CREATE_MOTHERDUCK_INDEXES_SQL)
