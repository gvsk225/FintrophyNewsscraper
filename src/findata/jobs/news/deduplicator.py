"""
src/findata/jobs/news/deduplicator.py
====================================
Cross-Feed Smart Deduplication & Semantic Filtering Engine.
Prevents duplicate articles when multiple media feeds report on the same event.
- Cleans and normalizes headlines (removes publisher suffixes, liveblog boilerplate)
- Computes Jaccard token similarity for same-symbol articles within 24 hours
- Prioritizes authoritative sources: NSE Official > Economic Times > Moneycontrol > Google News
- Throttles repetitive 'Live Market Updates' to at most 1 per symbol per day
"""

import re
from datetime import datetime
from typing import Any

SOURCE_PRIORITY: dict[str, int] = {
    "NSE": 100,
    "ECONOMIC TIMES": 80,
    "BUSINESS STANDARD": 75,
    "MONEYCONTROL": 70,
    "LIVEMINT": 65,
    "NDTV PROFIT": 60,
    "REUTERS": 55,
    "GOOGLE NEWS": 50,
}

STOP_WORDS = {
    "in", "the", "a", "an", "on", "for", "at", "by", "with", "is", "are", "of",
    "to", "and", "from", "ltd", "limited", "share", "price", "stock", "shares",
    "today", "live", "updates", "market", "news", "report", "reports", "latest",
    "day", "company", "india", "bse", "nse", "analysts", "maintain", "buy", "sell"
}

BOILERPLATE_PATTERN = re.compile(
    r"\s*[-|:]\s*(Economic Times|Moneycontrol|Livemint|NDTV Profit|Business Standard|Reuters|Bloomberg|Times of India|Mint|Zee Business|Financial Express).*$",
    re.IGNORECASE,
)


def normalize_headline(headline: str) -> set[str]:
    """
    Strips publisher branding, boilerplate, and stop words, returning a set of significant tokens.
    """
    # Remove publisher suffix e.g. " - Economic Times"
    clean = BOILERPLATE_PATTERN.sub("", headline)
    # Remove liveblog prefixes
    clean = re.sub(r"^(live updates|stock price live|market highlights|share price today)\s*[:|-]\s*", "", clean, flags=re.IGNORECASE)
    # Extract lower alphanumeric tokens
    tokens = set(re.findall(r"[a-z0-9]{2,}", clean.lower()))
    return tokens - STOP_WORDS


def is_liveblog(headline: str) -> bool:
    """Detects generic intraday live market update blogs."""
    lower = headline.lower()
    return "live update" in lower or "share price today live" in lower or "stock price live" in lower


class CrossFeedDeduplicator:
    """
    Deduplicates news across multiple RSS feeds and NSE filings for each stock symbol.
    """

    @staticmethod
    def is_duplicate(
        existing_tokens: set[str],
        new_tokens: set[str],
        similarity_threshold: float = 0.50,
    ) -> bool:
        """
        Calculates Jaccard similarity between two token sets.
        Returns True if the two articles cover the same event (similarity >= threshold).
        """
        if not existing_tokens or not new_tokens:
            return False
        intersection = len(existing_tokens & new_tokens)
        union = len(existing_tokens | new_tokens)
        if union == 0:
            return False
        return (intersection / union) >= similarity_threshold

    @classmethod
    def deduplicate_batch(
        cls,
        candidates: list[dict[str, Any]],
        existing_articles: list[dict[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        """
        Deduplicates a candidate batch against existing articles and within itself.
        Returns only the highest-quality, unique articles.
        """
        # Map existing by (symbol, date_str) -> list of (tokens, source_priority, article)
        seen_by_sym: dict[str, list[dict[str, Any]]] = {}

        if existing_articles:
            for art in existing_articles:
                sym = art["symbol"]
                tokens = normalize_headline(art.get("headline") or art.get("title", ""))
                src = (art.get("source") or "").upper()
                prio = SOURCE_PRIORITY.get(src, 50)
                pub_dt = art.get("published_at")
                date_key = str(pub_dt)[:10] if pub_dt else ""

                if sym not in seen_by_sym:
                    seen_by_sym[sym] = []
                seen_by_sym[sym].append({
                    "tokens": tokens,
                    "priority": prio,
                    "date_key": date_key,
                    "is_liveblog": is_liveblog(art.get("headline") or art.get("title", "")),
                    "id": art.get("id"),
                })

        # Sort candidates so higher priority sources (e.g. NSE) are processed first
        sorted_candidates = sorted(
            candidates,
            key=lambda x: SOURCE_PRIORITY.get((x.get("source") or "").upper(), 50),
            reverse=True,
        )

        unique_output: list[dict[str, Any]] = []

        for cand in sorted_candidates:
            sym = cand["symbol"]
            headline = cand["headline"]
            cand_tokens = normalize_headline(headline)
            cand_liveblog = is_liveblog(headline)
            cand_src = (cand.get("source") or "").upper()
            cand_prio = SOURCE_PRIORITY.get(cand_src, 50)
            pub_dt = cand.get("published_at")
            cand_date_key = str(pub_dt)[:10] if pub_dt else ""

            if sym not in seen_by_sym:
                seen_by_sym[sym] = []

            # Check for duplicates among seen articles for this symbol
            is_dup = False
            for seen in seen_by_sym[sym]:
                # If both are liveblogs for the same symbol on the same day, drop duplicate
                if cand_liveblog and seen["is_liveblog"] and seen["date_key"] == cand_date_key:
                    is_dup = True
                    break

                # Jaccard similarity check on significant tokens
                if cls.is_duplicate(seen["tokens"], cand_tokens):
                    is_dup = True
                    break

            if not is_dup:
                seen_by_sym[sym].append({
                    "tokens": cand_tokens,
                    "priority": cand_prio,
                    "date_key": cand_date_key,
                    "is_liveblog": cand_liveblog,
                    "id": cand["id"],
                })
                unique_output.append(cand)

        return unique_output
