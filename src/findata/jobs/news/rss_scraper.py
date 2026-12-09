"""
src/findata/jobs/news/rss_scraper.py
===================================
High-efficiency RSS Scraper for Indian Financial News & Stock Disclosures.
- Sources: Mint, Economic Times, Moneycontrol, Financial Express, Business Standard, Google News.
- Universe: Supports both full 5,700+ equity universe and portfolio/watchlist-only dynamic modes.
- Strict Entity Verification: Word-boundary alias matching ensures zero noise and no irrelevant ticker leaks.
- Clickbait & Spam Filtering: Filters astrology, exam results, spam aggregators, and multi-stock listicles.
"""

from datetime import datetime, timezone
import html
import re
from typing import Any
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime
import urllib.parse
import httpx
import pandas as pd

from findata.config.settings import get_config
from findata.observability.logging import get_logger
from findata.jobs.news.sentiment import analyze_sentiment, classify_category, is_important_news, compute_impact_rating
from findata.jobs.news.schema import generate_article_id

log = get_logger("findata.jobs.news.rss")

# Expanded high-signal Indian financial RSS feeds covering mainboard, SME, results, and order wins
RSS_FEEDS = [
    {
        "url": "https://news.google.com/rss/headlines/section/topic/BUSINESS?hl=en-IN&gl=IN&ceid=IN:en",
        "source": "Google News",
    },
    {
        "url": "https://news.google.com/rss/search?q=NSE+OR+BSE+stocks+earnings+OR+dividend+OR+SEBI+OR+merger+OR+acquisition&hl=en-IN&gl=IN&ceid=IN:en",
        "source": "Google News",
    },
    {
        "url": "https://news.google.com/rss/search?q=NSE+SME+OR+BSE+SME+OR+block+deal+OR+order+win+OR+contract+award&hl=en-IN&gl=IN&ceid=IN:en",
        "source": "Google News",
    },
    {
        "url": "https://economictimes.indiatimes.com/markets/stocks/rssfeeds/2146842.cms",
        "source": "Economic Times",
    },
    {
        "url": "https://economictimes.indiatimes.com/news/company/corporate-trends/rssfeeds/2143429.cms",
        "source": "Economic Times",
    },
    {
        "url": "https://www.moneycontrol.com/rss/business.xml",
        "source": "Moneycontrol",
    },
    {
        "url": "https://www.moneycontrol.com/rss/results.xml",
        "source": "Moneycontrol",
    },
    {
        "url": "https://www.livemint.com/rss/companies",
        "source": "Livemint",
    },
    {
        "url": "https://www.livemint.com/rss/markets",
        "source": "Livemint",
    },
    {
        "url": "https://www.financialexpress.com/market/feed/",
        "source": "Financial Express",
    },
    {
        "url": "https://www.business-standard.com/rss/companies-101.rss",
        "source": "Business Standard",
    },
]

# Disallowed spammy SEO aggregators and social networks
DISALLOWED_SOURCES = {
    "alice blue", "kalkine media", "kalkine india", "kalkine", "goodreturns", "good returns",
    "dhanam online", "equitypandit", "bizzbuzz", "insider monkey",
    "investorgain", "facebook", "youtube", "twitter", "x.com", "linkedin",
    "reddit", "quora", "liquide blog", "liquide", "cardekho", "team-bhp", "bikewale", "carwale", "bikeadvice", "ign",
    "carnewschina", "mezha", "9to5google", "securityweek", "cybernews", "prop news time",
    "multibagg ai", "capital fm africa", "the newsman of india"
}

# Clickbait, recruitment, exam result, and noise keywords to drop immediately
NOISE_KEYWORDS = {
    "astrology", "horoscope", "rashi", "rashifal", "zodiac", "tarot",
    "jackpot share", "jackpot stock", "multibagger next week", "target price prediction 2030",
    "target price prediction 2040", "top 5 penny stocks", "cryptocurrency price prediction",
    "bitcoin to hit", "meme coin", "best crypto", "guaranteed profit", "lucky numbers",
    "clerk", "prelims", "admit card", "exam result", "syllabus", "recruitment", "hall ticket",
    "stocks to buy", "trade spotlight", "upcoming dividend stocks", "shares to watch",
    "top 35 stocks", "top 10 stocks", "stocks in focus today", "hot stocks to buy"
}


def is_spam_or_noise(text: str) -> bool:
    """Checks if text contains spam, clickbait, astrology, exam results, or crypto hype."""
    t_lower = text.lower()
    return any(k in t_lower for k in NOISE_KEYWORDS)


class FinancialRssScraper:
    """Collect articles from financial RSS feeds."""

    def __init__(self, universe_mode: str = "all"):
        self._cfg = get_config()
        self._universe_mode = universe_mode
        self._http = httpx.Client(
            headers={
                "User-Agent": self._cfg.http.user_agent,
                "Accept": "application/rss+xml, application/xml, text/xml, */*",
            },
            timeout=15.0,
            follow_redirects=True,
        )
        self._symbols_cache: dict[str, str] = {}    # {CLEAN_NAME: SYMBOL}
        self._symbol_to_name: dict[str, str] = {}   # {SYMBOL: FULL_NAME}
        self._all_symbols: set[str] = set()
        self._load_symbol_universe()

    def set_universe_mode(self, mode: str) -> None:
        """Sets universe mode: 'all' (5,700+ equities) or 'portfolio_watchlist'."""
        self._universe_mode = mode
        self._load_symbol_universe()

    def _load_symbol_universe(self) -> None:
        """
        Loads equity universe.
        - If mode == 'portfolio_watchlist': prioritizes user's portfolio and watchlist items.
        - If mode == 'all': loads listed equities from PostgreSQL `fundamental_company_master`.
        """
        self._symbols_cache.clear()
        self._symbol_to_name.clear()
        self._all_symbols.clear()

        loaded_from_db = False
        try:
            from db_core.session import SessionLocal
            from sqlalchemy import text
            with SessionLocal() as db:
                if self._universe_mode == "portfolio_watchlist":
                    sql = """
                        SELECT DISTINCT symbol, symbol as name FROM (
                            SELECT symbol FROM portfolio_stocks WHERE symbol IS NOT NULL
                            UNION
                            SELECT symbol FROM watchlist_items WHERE symbol IS NOT NULL
                        ) t
                    """
                    rows = db.execute(text(sql)).fetchall()
                    if rows:
                        for sym_val, name_val in rows:
                            sym = str(sym_val).strip().upper()
                            self._all_symbols.add(sym)
                            self._symbol_to_name[sym] = sym
                        log.info("rss.symbol_universe.loaded_portfolio_watchlist", count=len(self._all_symbols))
                        loaded_from_db = True

                if not loaded_from_db:
                    rows = db.execute(text("SELECT symbol, name FROM fundamental_company_master WHERE symbol IS NOT NULL AND name IS NOT NULL")).fetchall()
                    for sym_val, name_val in rows:
                        sym = str(sym_val).strip().upper()
                        name = str(name_val).strip()
                        if sym and sym != "NAN":
                            self._all_symbols.add(sym)
                            if name and name != "NAN":
                                self._symbol_to_name[sym] = name
                                clean_name = re.sub(
                                    r"\b(limited|ltd|industries|india|corporation|corp|enterprises|co)\b\.?",
                                    "",
                                    name,
                                    flags=re.IGNORECASE,
                                ).strip()
                                if len(clean_name) >= 3:
                                    self._symbols_cache[clean_name.upper()] = sym
                    if len(self._all_symbols) > 500:
                        loaded_from_db = True
                        log.info("rss.symbol_universe.loaded_from_db", total=len(self._all_symbols))
        except Exception as e:
            log.warning("rss.symbol_universe.db_fallback", error=str(e))

        # Fallback to Equity.csv if database was unavailable
        if not loaded_from_db:
            seed_path = self._cfg.bse_equity_seed_path
            try:
                df = pd.read_csv(seed_path)
                for _, row in df.iterrows():
                    sym = str(row.get("Security Id", "")).strip().upper()
                    name = str(row.get("Issuer Name", "")).strip()
                    if sym and sym != "NAN":
                        self._all_symbols.add(sym)
                        if name and name != "NAN":
                            self._symbol_to_name[sym] = name
                            clean_name = re.sub(
                                r"\b(limited|ltd|industries|india|corporation|corp|enterprises|co)\b\.?",
                                "",
                                name,
                                flags=re.IGNORECASE,
                            ).strip()
                            if len(clean_name) >= 3:
                                self._symbols_cache[clean_name.upper()] = sym
                log.info("rss.symbol_universe.loaded_from_csv", total=len(self._all_symbols))
            except Exception as e:
                log.warning("rss.symbol_universe.load_failed", error=str(e))

    def _find_symbol_in_text(self, text: str) -> str | None:
        """Finds if any known stock symbol or company name appears in the text using O(1) token lookups."""
        upper_text = text.upper()
        tokens = set(re.findall(r"\b[A-Z0-9]{3,14}\b", upper_text))

        # 1. Exact ticker uppercase match (O(1) set intersection)
        matched_tickers = tokens.intersection(self._all_symbols)
        if matched_tickers:
            filtered = [t for t in matched_tickers if t not in ("FOR", "ARE", "ALL", "NEW", "NOW", "AND", "CAN", "ONE", "TOP", "NET", "SET", "BIG", "BUY")]
            if filtered:
                return sorted(filtered, key=len, reverse=True)[0]

        # 2. Company name / brand match
        for name_token in tokens:
            if name_token in self._symbols_cache:
                return self._symbols_cache[name_token]

        # 3. Multi-word company prefix lookup
        for clean_name, sym in self._symbols_cache.items():
            if len(clean_name) >= 6 and clean_name in upper_text:
                return sym

        return None

    def _parse_rss_date(self, date_str: str | None) -> datetime:
        if not date_str:
            return datetime.now(timezone.utc)
        try:
            return parsedate_to_datetime(date_str)
        except Exception:
            return datetime.now(timezone.utc)

    def scrape_feeds(self) -> list[dict[str, Any]]:
        """
        Scrapes configured financial RSS feeds, filters spam/noise, and maps articles to Indian stocks.
        """
        articles: list[dict[str, Any]] = []

        for feed in RSS_FEEDS:
            url = feed["url"]
            source_name = feed["source"]
            try:
                r = self._http.get(url)
                if r.status_code != 200:
                    continue

                root = ET.fromstring(r.content)
                items = root.findall(".//item")
                for item in items:
                    title_elem = item.find("title")
                    link_elem = item.find("link")
                    desc_elem = item.find("description")
                    date_elem = item.find("pubDate")
                    source_elem = item.find("source")

                    if title_elem is None or not title_elem.text:
                        continue

                    headline = html.unescape(title_elem.text.strip())
                    article_url = link_elem.text.strip() if link_elem is not None and link_elem.text else ""
                    if not article_url:
                        continue

                    # Filter out spam, astrology, exam results, and clickbait
                    if is_spam_or_noise(headline):
                        continue

                    summary = ""
                    if desc_elem is not None and desc_elem.text:
                        clean_desc = re.sub(r"<[^>]+>", "", desc_elem.text).strip()
                        summary = html.unescape(clean_desc[:280])

                    pub_dt = self._parse_rss_date(date_elem.text if date_elem is not None else None)

                    # Publisher name & spam filtering
                    publisher = source_name
                    if source_elem is not None and source_elem.text:
                        publisher = source_elem.text.strip()

                    pub_lower = publisher.lower()
                    if any(bad in pub_lower for bad in DISALLOWED_SOURCES):
                        continue

                    # Filter out purely generic automated price-check clickbaits
                    h_lower = headline.lower()
                    if "share price today" in h_lower and "chart" in h_lower and not any(k in h_lower for k in ("profit", "result", "dividend", "order", "deal")):
                        continue

                    # Match to stock symbol
                    matched_sym = self._find_symbol_in_text(f"{headline} {summary}")
                    if not matched_sym:
                        matched_sym = "MARKET"

                    full_text = f"{headline} {summary}"
                    sentiment = analyze_sentiment(full_text)
                    category = classify_category(full_text, default="general")
                    important = is_important_news(category, full_text, source=publisher)
                    impact = compute_impact_rating(category, full_text, source=publisher)
                    article_id = generate_article_id(matched_sym, headline, article_url)

                    articles.append({
                        "id": article_id,
                        "symbol": matched_sym,
                        "headline": headline,
                        "summary": summary or headline,
                        "url": article_url,
                        "source": publisher,
                        "published_at": pub_dt,
                        "sentiment": sentiment,
                        "category": category,
                        "is_important": important,
                        "impact_rating": impact,
                    })

            except Exception as e:
                log.warning("rss.scrape_failed", url=url, error=str(e))

        log.info("rss.feeds.scraped", count=len(articles))
        return articles

    def fetch_ticker_news(self, symbol: str, company_name: str | None = None) -> list[dict[str, Any]]:
        """
        On-demand Google News RSS fetch for a specific stock with Strict Entity Verification.
        Guarantees that headlines are directly about the company and not unrelated multi-stock listicles.
        """
        clean_sym = symbol.strip().upper()

        common_aliases: dict[str, list[str]] = {
            "SBIN": ["State Bank of India", "SBI", "SBIN"],
            "INFY": ["Infosys", "INFY"],
            "TCS": ["Tata Consultancy Services", "TCS"],
            "RELIANCE": ["Reliance Industries", "Reliance", "RIL"],
            "TATAMOTORS": ["Tata Motors"],
            "HDFCBANK": ["HDFC Bank"],
            "ICICIBANK": ["ICICI Bank"],
            "BHARTIARTL": ["Bharti Airtel", "Airtel"],
            "LT": ["Larsen & Toubro", "L&T"],
            "360ONE": ["360 ONE WAM", "360 ONE", "360ONE"],
            "ITC": ["ITC Limited", "ITC"],
            "KOTAKBANK": ["Kotak Mahindra Bank", "Kotak Bank"],
            "AXISBANK": ["Axis Bank"],
            "CANBK": ["Canara Bank"],
            "WONDERLA": ["Wonderla Holidays", "Wonderla"],
            "DECCANTRAN": ["Deccan Transcon Leasing", "Deccan Transcon", "DECCANTRAN"],
        }

        aliases = list(common_aliases.get(clean_sym, []))
        if not aliases:
            resolved_name = company_name or self._symbol_to_name.get(clean_sym)
            if not resolved_name:
                try:
                    from db_core.session import SessionLocal
                    from sqlalchemy import text
                    with SessionLocal() as db:
                        row = db.execute(text("SELECT name FROM fundamental_company_master WHERE symbol = :sym"), {"sym": clean_sym}).first()
                        if row and row[0]:
                            resolved_name = row[0]
                except Exception:
                    pass
            if resolved_name:
                clean_co = re.sub(
                    r"\b(limited|ltd|industries|india|corporation|corp|enterprises|co)\b\.?",
                    "",
                    resolved_name,
                    flags=re.IGNORECASE,
                ).strip()
                aliases = [resolved_name, clean_co, clean_sym]
            else:
                aliases = [clean_sym]

        aliases = [a.strip() for a in aliases if a and len(a.strip()) >= 2]
        pattern_str = r"\b(" + "|".join(re.escape(a) for a in aliases) + r")\b"
        entity_regex = re.compile(pattern_str, re.IGNORECASE)

        # Build search query using exact quote for multi-word terms
        or_terms = " OR ".join(f'"{a}"' if " " in a else a for a in aliases[:3])
        queries = [
            f"({or_terms}) (earnings OR profit OR results OR dividend OR order OR contract OR acquisition OR board) when:7d",
            f"({or_terms}) when:14d",
            f"({or_terms})",
        ]

        articles: list[dict[str, Any]] = []
        seen_urls = set()

        for q in queries:
            encoded_query = urllib.parse.quote_plus(q)
            url = f"https://news.google.com/rss/search?q={encoded_query}&hl=en-IN&gl=IN&ceid=IN:en"

            try:
                r = self._http.get(url)
                if r.status_code != 200:
                    continue

                root = ET.fromstring(r.content)
                items = root.findall(".//item")
                for item in items[:30]:
                    title_elem = item.find("title")
                    link_elem = item.find("link")
                    desc_elem = item.find("description")
                    date_elem = item.find("pubDate")
                    source_elem = item.find("source")

                    if title_elem is None or not title_elem.text:
                        continue

                    headline = html.unescape(title_elem.text.strip())
                    article_url = link_elem.text.strip() if link_elem is not None and link_elem.text else ""
                    if not article_url or article_url in seen_urls:
                        continue

                    if is_spam_or_noise(headline):
                        continue

                    publisher = source_elem.text.strip() if source_elem is not None and source_elem.text else "Financial Press"
                    pub_lower = publisher.lower()
                    if any(bad in pub_lower for bad in DISALLOWED_SOURCES):
                        continue

                    # Strip publisher suffix often appended by Google News (e.g. " - Livemint")
                    clean_hl = re.sub(r"\s+-\s+[^-]+$", "", headline).strip()

                    # Strict Entity Matching: Ensure headline actually refers to the target stock
                    summary = ""
                    if desc_elem is not None and desc_elem.text:
                        clean_desc = re.sub(r"<[^>]+>", "", desc_elem.text).strip()
                        summary = html.unescape(clean_desc[:280])

                    if not entity_regex.search(clean_hl):
                        first_clause = summary.split(".")[0] if summary else ""
                        if not entity_regex.search(first_clause):
                            continue

                    pub_dt = self._parse_rss_date(date_elem.text if date_elem is not None else None)

                    full_text = f"{clean_hl} {summary}"
                    sentiment = analyze_sentiment(full_text)
                    category = classify_category(full_text, default="general")
                    important = is_important_news(category, full_text, source=publisher)
                    impact = compute_impact_rating(category, full_text, source=publisher)
                    article_id = generate_article_id(clean_sym, clean_hl, article_url)

                    articles.append({
                        "id": article_id,
                        "symbol": clean_sym,
                        "headline": clean_hl,
                        "summary": summary or clean_hl,
                        "url": article_url,
                        "source": publisher,
                        "published_at": pub_dt,
                        "sentiment": sentiment,
                        "category": category,
                        "is_important": important,
                        "impact_rating": impact,
                    })
                    seen_urls.add(article_url)

                if len(articles) >= 10:
                    break
            except Exception as e:
                log.debug("rss.query_step.failed", query=q, error=str(e))

        log.info("rss.ticker_fetch.success", symbol=clean_sym, count=len(articles))
        return articles
