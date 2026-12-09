"""
src/findata/sources/nse/endpoints.py
====================================
Canonical endpoint catalog for National Stock Exchange (NSE) data sources.

Backed by centralized settings in `findata.config.settings.Config.nse`.
"""

from findata.config.settings import get_config

_nse_cfg = get_config().nse

# ── Base URLs ─────────────────────────────────────────────────────────────────
BASE_URL: str = _nse_cfg.base_url
ARCHIVES_BASE_URL: str = "https://nsearchives.nseindia.com"

# ── Static Reference & Security Master ────────────────────────────────────────
SECURITIES_AVAILABLE_URL: str = _nse_cfg.securities_available_url

# ── Bhavcopy and Market Archives ──────────────────────────────────────────────
# Daily Capital Market EOD Bhavcopy Zip
CM_BHAVCOPY_URL_TEMPLATE: str = f"{ARCHIVES_BASE_URL}/content/cm/BhavCopy_NSE_CM_{{date_str}}.csv.zip"

# Daily Security-wise Delivery Position (MTO)
CM_DELIVERY_URL_TEMPLATE: str = f"{ARCHIVES_BASE_URL}/archives/equities/mto/MTO_{{date_str}}.DAT"

# Daily Capital Market Historical Volatility (CMVOLT)
CM_VOLATILITY_URL_TEMPLATE: str = f"{ARCHIVES_BASE_URL}/archives/nsccl/volt/CMVOLT_{{date_str}}.CSV"

# Daily Futures & Options EOD Bhavcopy Zip
FO_BHAVCOPY_URL_TEMPLATE: str = f"{ARCHIVES_BASE_URL}/content/fo/BhavCopy_NSE_FO_{{date_str}}.csv.zip"

# Daily Index Closing Valuations
INDEX_CLOSE_ALL_URL_TEMPLATE: str = f"{ARCHIVES_BASE_URL}/content/indices/ind_close_all_{{date_str}}.csv"

# ── Live API Feeds (Requires Cookie-authenticated NseSession) ─────────────────
API_ALL_INDICES_URL: str = f"{BASE_URL}/api/allIndices"
API_FII_DII_ACTIVITY_URL: str = f"{BASE_URL}/api/reports-indices-fii-dii-trading-activity"
API_CORPORATE_ACTIONS_URL: str = f"{BASE_URL}/api/corporates-corporateActions?index=equities"
API_LIVE_EQUITY_URL: str = f"{BASE_URL}/api/market-data/live-equity-market"

# ── Session Warm-Up URLs (Used for Akamai cookie bootstrapping) ───────────────
WARMUP_URLS: list[str] = [
    f"{BASE_URL}{p}" if p.startswith("/") else f"{BASE_URL}/{p}"
    for p in _nse_cfg.warmup_paths
]
