from __future__ import annotations

import json
import logging
import os
import tempfile
from datetime import date, datetime, timedelta, timezone
from typing import Optional

logger = logging.getLogger("findata.market_calendar")

try:
    from zoneinfo import ZoneInfo
    IST = ZoneInfo("Asia/Kolkata")
except Exception:
    IST = timezone(timedelta(hours=5, minutes=30))

CACHE_FILE = os.path.join(tempfile.gettempdir(), "findata_nse_holidays.json")
CACHE_TTL_SECONDS = 86400

FALLBACK_HOLIDAYS_STATIC = {
    # 2024
    date(2024, 1, 22), date(2024, 1, 26), date(2024, 3, 8), date(2024, 3, 25),
    date(2024, 3, 29), date(2024, 4, 11), date(2024, 4, 17), date(2024, 5, 1),
    date(2024, 5, 20), date(2024, 6, 17), date(2024, 7, 17), date(2024, 8, 15),
    date(2024, 10, 2), date(2024, 11, 1), date(2024, 11, 15), date(2024, 11, 20), date(2024, 12, 25),
    # 2025
    date(2025, 2, 26), date(2025, 3, 14), date(2025, 3, 31), date(2025, 4, 10),
    date(2025, 4, 14), date(2025, 4, 18), date(2025, 5, 1), date(2025, 6, 7),
    date(2025, 7, 6), date(2025, 8, 15), date(2025, 8, 27), date(2025, 10, 2),
    date(2025, 10, 21), date(2025, 10, 22), date(2025, 11, 5), date(2025, 12, 25),
    # 2026
    date(2026, 1, 15), date(2026, 1, 26), date(2026, 3, 3), date(2026, 3, 26),
    date(2026, 3, 31), date(2026, 4, 3), date(2026, 4, 14), date(2026, 5, 1),
    date(2026, 5, 28), date(2026, 6, 26), date(2026, 9, 14), date(2026, 10, 2),
    date(2026, 10, 20), date(2026, 11, 10), date(2026, 11, 24), date(2026, 12, 25),
}

class MarketCalendarService:
    """Resolve IST trading dates from the exchange calendar, cache and fallback data."""

    _mem_cache: dict[str, set[date]] = {}

    def __init__(self, segment: str = "CM") -> None:
        self.segment = segment.upper()
        self._holidays: set[date] = self._resolve_holidays(self.segment)

    def _resolve_holidays(self, segment: str) -> set[date]:
        if segment in self._mem_cache:
            return self._mem_cache[segment]

        cached_data = self._read_file_cache()
        if cached_data and segment in cached_data:
            holidays = {datetime.strptime(d, "%Y-%m-%d").date() for d in cached_data[segment]}
            self._mem_cache[segment] = holidays
            return holidays

        live_holidays = self._fetch_live_api()
        if live_holidays and segment in live_holidays:
            self._write_file_cache(live_holidays)
            for seg, dates in live_holidays.items():
                self._mem_cache[seg] = dates
            return live_holidays[segment]

        logger.info("Using Tier 3 built-in fallback holidays for segment=%s", segment)
        self._mem_cache[segment] = FALLBACK_HOLIDAYS_STATIC
        return FALLBACK_HOLIDAYS_STATIC

    def _fetch_live_api(self) -> Optional[dict[str, set[date]]]:
        try:
            from findata.sources.nse.session import NseSession
            session = NseSession()
            session._bootstrap() # Warmup
            
            payload = session.get_json("/api/holiday-master?type=trading")
            result: dict[str, set[date]] = {}

            for seg, entries in payload.items():
                if isinstance(entries, list):
                    date_set: set[date] = set()
                    for item in entries:
                        raw_date = item.get("tradingDate")
                        if raw_date:
                            try:
                                d = datetime.strptime(raw_date.strip(), "%d-%b-%Y").date()
                                date_set.add(d)
                            except ValueError:
                                pass
                    result[seg] = date_set
            session.close()
            return result if result else None
        except Exception as e:
            logger.warning("Failed to fetch live holidays from NSE API: %s", e)
            return None

    def _read_file_cache(self) -> Optional[dict[str, list[str]]]:
        try:
            if not os.path.exists(CACHE_FILE):
                return None
            mtime = os.path.getmtime(CACHE_FILE)
            if (datetime.now() - datetime.fromtimestamp(mtime)).total_seconds() > CACHE_TTL_SECONDS:
                return None
            with open(CACHE_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return None

    def _write_file_cache(self, holidays_dict: dict[str, set[date]]) -> None:
        try:
            serializable = {
                seg: [d.strftime("%Y-%m-%d") for d in sorted(dates)]
                for seg, dates in holidays_dict.items()
            }
            with open(CACHE_FILE, "w", encoding="utf-8") as f:
                json.dump(serializable, f, indent=2)
        except Exception:
            pass

    @staticmethod
    def today_ist() -> date:
        try:
            return datetime.now(IST).date()
        except Exception:
            return (datetime.utcnow() + timedelta(hours=5, minutes=30)).date()

    def is_business_day(self, day: date) -> bool:
        if day.weekday() >= 5:
            return False
        return day not in self._holidays

    def previous_business_day(self, day: date) -> date:
        previous = day - timedelta(days=1)
        while not self.is_business_day(previous):
            previous -= timedelta(days=1)
        return previous

    def next_business_day(self, day: date) -> date:
        nxt = day + timedelta(days=1)
        while not self.is_business_day(nxt):
            nxt += timedelta(days=1)
        return nxt

    def resolve_trade_date(self, trade_date: str | date | None = None) -> date:
        """
        Auto-resolves the requested date. If no date is given, defaults to today.
        If the resolved date is a holiday or weekend, it AUTOMATICALLY falls back to 
        the previous valid trading day.
        """
        if trade_date is None:
            requested = self.today_ist()
        elif isinstance(trade_date, date):
            requested = trade_date
        elif isinstance(trade_date, str):
            cleaned = trade_date.strip()
            if not cleaned or cleaned.lower() in ("none", "null"):
                requested = self.today_ist()
            else:
                try:
                    requested = datetime.strptime(cleaned, "%Y-%m-%d").date()
                except ValueError:
                    requested = self.today_ist()
        else:
            requested = self.today_ist()

        if self.is_business_day(requested):
            return requested

        # The core auto-fallback you requested
        return self.previous_business_day(requested)
