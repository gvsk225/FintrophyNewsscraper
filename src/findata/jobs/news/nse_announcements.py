"""
src/findata/jobs/news/nse_announcements.py
==========================================
Scrapes official corporate announcements & filings directly from NSE India.
- Real-time exchange disclosures (earnings, board meetings, dividends, acquisitions)
- Provides verified PDF attachment URLs
- Covers all listed Indian equities & NSE Emerge SME equities
- Supports both universe sweep and single-ticker deep query
"""

from datetime import datetime, timedelta
import html
from typing import Any
from findata.observability.logging import get_logger
from findata.sources.nse.session import NseSession
from findata.jobs.news.sentiment import analyze_sentiment, classify_category, is_important_news, compute_impact_rating
from findata.jobs.news.schema import generate_article_id

log = get_logger("findata.jobs.news.nse")


class NseAnnouncementsScraper:
    """Collect NSE corporate announcements for news processing."""

    def __init__(self, session: NseSession | None = None):
        self._session = session or NseSession()

    def _parse_items(self, raw_data: list[dict[str, Any]]) -> list[dict[str, Any]]:
        now = datetime.now()
        articles = []
        for item in raw_data:
            raw_sym = item.get("symbol")
            if not raw_sym:
                continue
            symbol = str(raw_sym).strip().upper()

            # Headline & Summary with HTML unescape
            desc = html.unescape(item.get("desc") or "Corporate Announcement")
            att_text = html.unescape(item.get("attchmntText") or desc)
            company_name = html.unescape(item.get("sm_name") or symbol)

            headline = f"{company_name}: {desc}"
            summary = att_text[:280] if att_text else headline

            # Official Attachment URL
            file_url = item.get("attchmntFile")
            if file_url and file_url.startswith("http"):
                url = file_url
            else:
                url = "https://www.nseindia.com/companies-listing/corporate-filings/announcements"

            # Parse publication timestamp
            sort_dt_str = item.get("sort_date")
            pub_dt = now
            if sort_dt_str:
                for fmt in ("%Y-%m-%d %H:%M:%S", "%d-%b-%Y %H:%M:%S"):
                    try:
                        pub_dt = datetime.strptime(sort_dt_str, fmt)
                        break
                    except ValueError:
                        pass

            full_text = f"{desc} {att_text}"
            sentiment = analyze_sentiment(full_text)
            category = classify_category(full_text, default="announcement")
            important = is_important_news(category, full_text, source="NSE")
            impact = compute_impact_rating(category, full_text, source="NSE")

            article_id = generate_article_id(symbol, headline, url)

            articles.append({
                "id": article_id,
                "symbol": symbol,
                "headline": headline,
                "summary": summary,
                "url": url,
                "source": "NSE",
                "published_at": pub_dt,
                "sentiment": sentiment,
                "category": category,
                "is_important": important,
                "impact_rating": impact,
            })
        return articles

    def fetch_recent_announcements(
        self,
        lookback_days: int = 2,
    ) -> list[dict[str, Any]]:
        """
        Fetches official corporate announcements for Indian equities & SMEs over the lookback window.
        """
        now = datetime.now()
        start = now - timedelta(days=lookback_days)
        from_str = start.strftime("%d-%m-%Y")
        to_str = now.strftime("%d-%m-%Y")

        articles: list[dict[str, Any]] = []

        # 1. Mainboard Equities
        try:
            data = self._session.get_json(
                "/api/corporate-announcements",
                referer="/companies-listing/corporate-filings/announcements",
                index="equities",
                from_date=from_str,
                to_date=to_str,
            )
            if isinstance(data, list):
                articles.extend(self._parse_items(data))
        except Exception as e:
            log.error("nse.announcements.equities_fetch_failed", error=str(e))

        # 2. SME Equities (NSE Emerge)
        try:
            data_sme = self._session.get_json(
                "/api/corporate-announcements",
                referer="/companies-listing/corporate-filings/announcements",
                index="sme",
                from_date=from_str,
                to_date=to_str,
            )
            if isinstance(data_sme, list):
                articles.extend(self._parse_items(data_sme))
        except Exception as e:
            log.debug("nse.announcements.sme_fetch_failed", error=str(e))

        log.info("nse.announcements.fetched", count=len(articles))
        return articles

    def fetch_symbol_announcements(
        self,
        symbol: str,
        lookback_days: int = 60,
    ) -> list[dict[str, Any]]:
        """
        Fetches official corporate announcements for a specific symbol directly from NSE.
        Checks both mainboard and SME indexes.
        """
        clean_sym = symbol.strip().upper()
        now = datetime.now()
        start = now - timedelta(days=lookback_days)
        from_str = start.strftime("%d-%m-%Y")
        to_str = now.strftime("%d-%m-%Y")

        for idx in ("equities", "sme"):
            try:
                data = self._session.get_json(
                    "/api/corporate-announcements",
                    referer="/companies-listing/corporate-filings/announcements",
                    index=idx,
                    symbol=clean_sym,
                    from_date=from_str,
                    to_date=to_str,
                )
                if isinstance(data, list) and len(data) > 0:
                    items = self._parse_items(data)
                    log.info("nse.symbol_announcements.found", symbol=clean_sym, index=idx, count=len(items))
                    return items
            except Exception as e:
                log.debug("nse.symbol_announcements.failed", symbol=clean_sym, index=idx, error=str(e))

        return []
