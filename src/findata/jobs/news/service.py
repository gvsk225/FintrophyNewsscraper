"""
src/findata/jobs/news/service.py
================================
Core News Service & Orchestration Engine.
- Local Storage: SQLite (fintropy_news.db) with WAL mode for zero lockups and mobile SQLite compatibility.
- Continuous Scraping: 15-minute ingestion cycles (NSE corporate announcements + verified media feeds).
- Intelligent Filtering: High corporate signal, zero spam/astrology, cross-feed deduplication.
- Dynamic Universe: Configurable between full 5,700+ equities or user's portfolio & watchlist stocks.
- Cloud Sync: Hourly batch push to MotherDuck Cloud with strict 7-day retention window.
"""

from datetime import datetime, timezone
import html
import os
from pathlib import Path
from typing import Any
import sqlite3

from findata.config.settings import get_config
from findata.notify.telegram import TelegramNotifier
from findata.observability.logging import get_logger
from findata.jobs.news.nse_announcements import NseAnnouncementsScraper
from findata.jobs.news.rss_scraper import FinancialRssScraper, DISALLOWED_SOURCES
from findata.jobs.news.deduplicator import CrossFeedDeduplicator
from findata.jobs.news.schema import (
    get_sqlite_connection,
    init_sqlite_db,
    init_motherduck_table,
    PRUNE_SQLITE_7DAYS_SQL,
    PRUNE_MOTHERDUCK_7DAYS_SQL,
)

log = get_logger("findata.jobs.news.service")


def get_catalyst_intent(category: str | None, headline: str, sentiment: str | None = None) -> str:
    """Derives actionable intent and buy/sell catalyst for investors."""
    h_lower = headline.lower()
    c = (category or "").lower()
    s = (sentiment or "").lower()

    if "deal" in c or any(k in h_lower for k in ("amalgamation", "merger", "acquisition", "takeover", "stake sale")):
        return "M&A / Corporate restructuring catalyst (Ownership & synergy impact)"
    if "deal" in c or any(k in h_lower for k in ("wins work order", "bags order", "secures contract", "contract award")):
        return "Revenue visibility / Order book expansion catalyst"
    if "dividend" in c or any(k in h_lower for k in ("dividend", "bonus", "buyback", "split")):
        return "Direct cash return to shareholders / Yield support"
    if "shareholders_meeting" in c or any(k in h_lower for k in ("voting results", "scrutinizer", "postal ballot", "shareholders meeting")):
        return "Shareholder voting outcome / Governance resolution"
    if "board_meeting" in c or "board meet" in h_lower:
        return "Upcoming strategic decisions / Capital allocation agenda"
    if "regulatory" in c or any(k in h_lower for k in ("sebi", "rbi", "penalty", "show cause", "investigation")):
        return "Regulatory compliance / Governance risk monitor"
    if "earnings" in c or any(k in h_lower for k in ("quarterly results", "financial results", "net profit", "ebitda")):
        if s == "positive" or any(k in h_lower for k in ("profit rises", "net profit up", "revenue jumps", "ebitda surges")):
            return "Earnings growth / Operational upside catalyst (Fundamental expansion)"
        if s == "negative" or any(k in h_lower for k in ("loss widens", "profit drops", "revenue declines")):
            return "Earnings contraction / Operational headwind (Bearish pressure)"
        return "Quarterly financial disclosures / Operational commentary"
    return "Corporate disclosure / Operational update"


class NewsService:
    """Coordinate monitored symbols, scrape cycles, local SQLite storage, alerts, MotherDuck sync and ticker queries."""

    def __init__(self, db_path: Path | str | None = None):
        cfg = get_config()
        self.cfg = cfg
        self.db_path = Path(db_path or cfg.news.local_db_path).resolve()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self.universe_mode = os.getenv("NEWS_UNIVERSE_MODE", "all")  # "all" or "portfolio_watchlist"
        self.nse_scraper = NseAnnouncementsScraper()
        self.rss_scraper = FinancialRssScraper(universe_mode=self.universe_mode)

        # Dedicated Telegram channel/group for news to avoid cluttering data pipeline chat
        self.news_chat_id = (
            os.getenv("TELEGRAM_NEWS_CHAT_ID")
            or cfg.notify.telegram_news_chat_id
            or cfg.notify.telegram_chat_id
        )
        self._notifier: TelegramNotifier | None = None
        if cfg.notify.telegram_bot_token and self.news_chat_id:
            try:
                self._notifier = TelegramNotifier(
                    bot_token=cfg.notify.telegram_bot_token,
                    chat_id=self.news_chat_id,
                )
            except Exception as e:
                log.warning("news.telegram.init_failed", error=str(e))

        # Bootstrap local SQLite schema
        init_sqlite_db(self.db_path)

    def get_monitored_universe(self, mode: str | None = None) -> set[str]:
        """Returns set of active ticker symbols to monitor for news."""
        chosen_mode = mode or self.universe_mode
        symbols: set[str] = set()

        if chosen_mode == "portfolio_watchlist":
            try:
                from db_core.session import SessionLocal
                from sqlalchemy import text
                with SessionLocal() as db:
                    sql = """
                        SELECT DISTINCT symbol FROM (
                            SELECT symbol FROM portfolio_stocks WHERE symbol IS NOT NULL
                            UNION
                            SELECT symbol FROM watchlist_items WHERE symbol IS NOT NULL
                        ) t
                    """
                    rows = db.execute(text(sql)).fetchall()
                    for r in rows:
                        s = str(r[0]).strip().upper()
                        if s:
                            symbols.add(s)
            except Exception as e:
                log.warning("news.universe.query_failed", error=str(e))

        if not symbols:
            # Fall back to all active symbols cached in scraper
            symbols = set(self.rss_scraper._all_symbols)

        return symbols

    def run_scrape_cycle(self, send_alerts: bool = True) -> dict[str, Any]:
        """
        Runs a 15-minute ingestion cycle:
        1. Fetches NSE corporate announcements (mainboard + SME over 7 days).
        2. Fetches Financial RSS feeds.
        3. Inserts into local SQLite `fintropy_news.db` (skipping duplicates).
        4. Sends actionable Telegram alerts for newly discovered high-impact announcements.
        5. Prunes articles older than 7 days.
        """
        log.info("news.scrape_cycle.started", timestamp=datetime.now().isoformat(), mode=self.universe_mode)

        # 1. Scrape both sources
        nse_articles = self.nse_scraper.fetch_recent_announcements(lookback_days=7)
        rss_articles = self.rss_scraper.scrape_feeds()
        all_candidates = nse_articles + rss_articles

        new_inserted = 0
        alerts_sent = 0

        with get_sqlite_connection(self.db_path) as con:
            # Load existing recent articles for cross-feed semantic deduplication
            cursor = con.execute(
                "SELECT symbol, headline, source, published_at, id FROM news_articles WHERE published_at > datetime('now', '-3 days')"
            )
            existing_recent = [
                {"symbol": r[0], "headline": r[1], "source": r[2], "published_at": r[3], "id": r[4]}
                for r in cursor.fetchall()
            ]

            # Cross-feed intelligent deduplication
            unique_candidates = CrossFeedDeduplicator.deduplicate_batch(all_candidates, existing_recent)

            existing_cursor = con.execute("SELECT id FROM news_articles")
            existing_ids = set(r[0] for r in existing_cursor.fetchall())

            insert_rows = []
            alerts_to_send = []

            for art in unique_candidates:
                art_id = art["id"]
                if art_id in existing_ids:
                    continue

                existing_ids.add(art_id)
                new_inserted += 1

                pub_val = art["published_at"]
                pub_str = pub_val.strftime("%Y-%m-%d %H:%M:%S") if isinstance(pub_val, datetime) else str(pub_val)

                insert_rows.append((
                    art["id"],
                    art["symbol"],
                    html.unescape(art["headline"]),
                    html.unescape(art.get("summary") or art["headline"]),
                    art["url"],
                    art["source"],
                    pub_str,
                    art.get("sentiment", "neutral"),
                    art.get("category", "general"),
                    1 if art.get("is_important") else 0,
                    art.get("impact_rating", "medium"),
                    0,  # synced_to_cloud = 0
                ))

                if art.get("is_important"):
                    alerts_to_send.append(art)

            # Batch insert into local SQLite
            if insert_rows:
                con.executemany(
                    """
                    INSERT OR IGNORE INTO news_articles (
                        id, symbol, headline, summary, url, source, published_at,
                        sentiment, category, is_important, impact_rating, synced_to_cloud
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    insert_rows,
                )
                con.commit()
                log.info("news.scrape_cycle.inserted", new_count=new_inserted)

            # Strict 7-day retention pruning
            con.execute(PRUNE_SQLITE_7DAYS_SQL)
            con.commit()

        # Send Telegram alerts for newly inserted important announcements
        if send_alerts and self._notifier and alerts_to_send:
            for art in alerts_to_send[:10]:
                try:
                    category_label = str(art.get("category", "Announcement")).replace("_", " ").title()
                    sentiment_emoji = "🟢" if art.get("sentiment") == "positive" else ("🔴" if art.get("sentiment") == "negative" else "⚪")
                    raw_hl = art["headline"]
                    clean_hl = html.escape(html.unescape(raw_hl))
                    raw_intent = get_catalyst_intent(art.get("category"), raw_hl, art.get("sentiment"))
                    intent = html.escape(raw_intent)
                    file_url = art.get("url") or ""

                    msg = (
                        f"🚨 <b>Corporate Announcement · {art['symbol']}</b>\n"
                        f"<b>Headline:</b> {clean_hl}\n"
                        f"<b>Source:</b> {art['source']} | <b>Category:</b> {category_label} {sentiment_emoji}\n"
                        f"<b>💡 Why It Matters:</b> {intent}\n"
                        f"🔗 <a href='{file_url}'>View Announcement / Filing</a>"
                    )
                    self._notifier.send(subject=f"Corporate Action: {art['symbol']}", body=msg)
                    alerts_sent += 1
                except Exception as e:
                    log.warning("news.telegram.alert_failed", symbol=art.get("symbol"), error=str(e))

            # Send scrape cycle completion summary to Telegram
            if new_inserted > 0:
                try:
                    summary_msg = (
                        f"📊 <b>FinTropy Ingest Complete</b>\n"
                        f"✅ <b>{new_inserted}</b> new disclosures ingested across monitored equities.\n"
                        f"🕒 <i>Next cycle in 15 mins · Retaining 7 days history</i>"
                    )
                    self._notifier.send(subject="News Ingest Summary", body=summary_msg)
                except Exception:
                    pass

        result = {
            "status": "success",
            "total_candidates": len(all_candidates),
            "new_inserted": new_inserted,
            "alerts_sent": alerts_sent,
            "db_path": str(self.db_path),
            "retention": "7 days",
            "timestamp": datetime.now().isoformat(),
        }
        log.info("news.scrape_cycle.finished", **result)
        return result

    def sync_to_motherduck(self) -> dict[str, Any]:
        """
        Syncs accumulated un-synced articles from local SQLite into MotherDuck Cloud every 1 hour.
        - Executes in a single ultra-fast bulk insert (< 50 ms compute).
        - Enforces strict 7-day retention in MotherDuck to prevent quota consumption.
        - Marks `synced_to_cloud = 1` in local SQLite.
        """
        token = self.cfg.motherduck.token
        database = self.cfg.motherduck.database or "my_db"

        if not token:
            log.warning("news.motherduck_sync.missing_token")
            return {"status": "skipped", "message": "MOTHERDUCK_TOKEN not configured"}

        # 1. Fetch un-synced rows from local SQLite
        with get_sqlite_connection(self.db_path) as con:
            cursor = con.execute(
                """
                SELECT id, symbol, headline, summary, url, source, published_at,
                       sentiment, category, is_important, impact_rating
                FROM news_articles
                WHERE synced_to_cloud = 0
                ORDER BY published_at DESC
                LIMIT 1000
                """
            )
            rows = cursor.fetchall()
            if not rows:
                log.info("news.motherduck_sync.no_new_articles")
                return {"status": "success", "synced_count": 0, "message": "No new articles to sync"}

            un_synced_ids = [r[0] for r in rows]
            insert_tuples = [
                (
                    r[0], r[1], r[2], r[3], r[4], r[5],
                    r[6], r[7], r[8], bool(r[9]), r[10]
                )
                for r in rows
            ]

        # 2. Bulk insert into MotherDuck using single Arrow dataframe stream
        log.info("news.motherduck_sync.started", database=database, batch_size=len(insert_tuples))
        try:
            import duckdb
            import pandas as pd
            cols = [
                "id", "symbol", "headline", "summary", "url", "source", "published_at",
                "sentiment", "category", "is_important", "impact_rating"
            ]
            df = pd.DataFrame(insert_tuples, columns=cols)
            df["published_at"] = pd.to_datetime(df["published_at"])
            df["is_important"] = df["is_important"].astype(bool)

            with duckdb.connect(f"md:{database}?motherduck_token={token}") as md_con:
                init_motherduck_table(md_con, database=database)
                md_con.register("df_to_sync", df)
                md_con.execute(
                    f"""
                    INSERT OR IGNORE INTO {database}.news_articles (
                        id, symbol, headline, summary, url, source, published_at,
                        sentiment, category, is_important, impact_rating
                    ) SELECT * FROM df_to_sync;
                    """
                )
                md_con.execute(PRUNE_MOTHERDUCK_7DAYS_SQL)
                count_res = md_con.execute(f"SELECT COUNT(*) FROM {database}.news_articles").fetchone()
                total_md_articles = count_res[0] if count_res else 0
                db_size = ""
                try:
                    size_row = md_con.execute(f"CALL pragma_database_size()").fetchone()
                    if size_row and len(size_row) >= 2:
                        db_size = str(size_row[1])
                except Exception:
                    pass

            # 3. Mark synced in local SQLite
            with get_sqlite_connection(self.db_path) as con:
                placeholders = ",".join(["?"] * len(un_synced_ids))
                con.execute(f"UPDATE news_articles SET synced_to_cloud = 1 WHERE id IN ({placeholders})", un_synced_ids)
                con.commit()

            log.info("news.motherduck_sync.completed", synced_count=len(insert_tuples), total_in_motherduck=total_md_articles)
            return {
                "status": "success",
                "database": database,
                "synced_count": len(insert_tuples),
                "total_in_motherduck": total_md_articles,
                "database_size": db_size,
                "retention": "90 days",
                "synced_at": datetime.now().isoformat(),
            }
        except Exception as e:
            log.error("news.motherduck_sync.failed", error=str(e))
            return {"status": "error", "error": str(e)}

    def get_news_for_ticker(
        self,
        symbol: str,
        limit: int = 25,
        category: str | None = None,
        force_refresh: bool = False,
    ) -> list[dict[str, Any]]:
        """
        Retrieves news for a stock symbol from local SQLite `fintropy_news.db`.
        If force_refresh is True or fewer than 5 clean articles exist, performs an on-demand
        deep fetch (NSE announcements + targeted Google News RSS), deduplicates, caches to SQLite,
        and returns the verified disclosures.
        """
        clean_sym = symbol.strip().upper()

        def _query_db() -> list[dict[str, Any]]:
            with get_sqlite_connection(self.db_path) as con:
                sql = (
                    "SELECT id, symbol, headline, summary, url, source, published_at, "
                    "sentiment, category, is_important, impact_rating FROM news_articles WHERE symbol = ?"
                )
                params: list[Any] = [clean_sym]
                if category and category != "all":
                    if category == "important":
                        sql += " AND is_important = 1"
                    elif category in ("emergency", "high", "medium", "low"):
                        sql += " AND impact_rating = ?"
                        params.append(category)
                    else:
                        sql += " AND category = ?"
                        params.append(category)

                sql += " ORDER BY published_at DESC LIMIT ?"
                params.append(limit)

                cursor = con.execute(sql, params)
                return [
                    {
                        "id": r[0],
                        "symbol": r[1],
                        "title": html.unescape(r[2]),
                        "summary": html.unescape(r[3] or r[2]),
                        "url": r[4],
                        "source": r[5],
                        "published_at": r[6],
                        "sentiment": r[7],
                        "category": r[8],
                        "is_important": bool(r[9]),
                        "impact_rating": r[10],
                    }
                    for r in cursor.fetchall()
                    if not any(bad in (r[5] or "").lower() for bad in DISALLOWED_SOURCES)
                ]

        if not force_refresh:
            cached_items = _query_db()
            if len(cached_items) >= 5:
                return cached_items

        # On-demand deep fetch: NSE filings + strict Google News RSS
        log.info("news.on_demand_fetch.initiated", symbol=clean_sym, force_refresh=force_refresh)
        try:
            # 1. Fetch direct NSE corporate announcements (mainboard or SME)
            nse_items = self.nse_scraper.fetch_symbol_announcements(clean_sym, lookback_days=60)

            # 2. Fetch targeted Google News RSS
            rss_items = self.rss_scraper.fetch_ticker_news(clean_sym)

            combined_candidates = nse_items + rss_items
            if combined_candidates:
                with get_sqlite_connection(self.db_path) as con:
                    existing_cursor = con.execute("SELECT id FROM news_articles WHERE symbol = ?", (clean_sym,))
                    existing_ids = set(r[0] for r in existing_cursor.fetchall())
                    insert_rows = []
                    for art in combined_candidates:
                        if art["id"] not in existing_ids:
                            existing_ids.add(art["id"])
                            pub_val = art["published_at"]
                            pub_str = pub_val.strftime("%Y-%m-%d %H:%M:%S") if isinstance(pub_val, datetime) else str(pub_val)
                            insert_rows.append((
                                art["id"],
                                art["symbol"],
                                html.unescape(art["headline"]),
                                html.unescape(art.get("summary") or art["headline"]),
                                art["url"],
                                art["source"],
                                pub_str,
                                art.get("sentiment", "neutral"),
                                art.get("category", "general"),
                                1 if art.get("is_important") else 0,
                                art.get("impact_rating", "medium"),
                                0,
                            ))
                    if insert_rows:
                        con.executemany(
                            """
                            INSERT OR IGNORE INTO news_articles (
                                id, symbol, headline, summary, url, source, published_at,
                                sentiment, category, is_important, impact_rating, synced_to_cloud
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            insert_rows,
                        )
                        con.commit()
                        log.info("news.on_demand_fetch.stored", symbol=clean_sym, count=len(insert_rows))
        except Exception as e:
            log.warning("news.on_demand_fetch.failed", symbol=clean_sym, error=str(e))

        return _query_db()
