"""
src/findata/config/constants.py
================================
Single source of truth for every constant and environment-variable-backed
configuration value used across ALL Prefect flows and jobs.

Backed by the centralized `findata.config.settings.Config` module.
No sensitive passwords or secrets are hardcoded here.
"""

from __future__ import annotations

import os
from dotenv import load_dotenv
from findata.config.settings import get_config

load_dotenv()
_cfg = get_config()

# ── Owner / metadata ──────────────────────────────────────────────────────────
FLOW_OWNER: str = _cfg.flow_owner

# ── Timezone ──────────────────────────────────────────────────────────────────
IST_TIMEZONE: str = _cfg.timezone

# ── Default retry policy ──────────────────────────────────────────────────────
DEFAULT_RETRIES: int = _cfg.default_retries
DEFAULT_RETRY_DELAY_SECONDS: int = _cfg.default_retry_delay_s  # 5 minutes

# ── Storage Configuration ─────────────────────────────────────────────────────
STORAGE_PRIMARY: str = _cfg.storage.primary
STORAGE_MIRRORS: list[str] = [m.strip() for m in os.getenv("STORAGE_MIRRORS", "").split(",") if m.strip()]

# Parquet Store Details
PARQUET_ROOT: str = _cfg.storage.parquet_root

# Iceberg Catalog (Cloudflare R2 Data Catalog / Lakekeeper)
ICEBERG_CATALOG_TYPE: str = _cfg.storage.catalog_type
ICEBERG_CATALOG_URI: str = _cfg.storage.catalog_uri
ICEBERG_WAREHOUSE_NAME: str = _cfg.storage.warehouse_name
ICEBERG_BSE_WAREHOUSE_NAME: str = _cfg.storage.bse_warehouse_name
ICEBERG_S3_ENDPOINT: str = _cfg.storage.s3_endpoint
ICEBERG_S3_REGION: str = _cfg.storage.s3_region
ICEBERG_S3_ACCESS_KEY_ID: str = _cfg.storage.s3_access_key_id
ICEBERG_S3_SECRET_ACCESS_KEY: str = _cfg.storage.s3_secret_access_key

# Raw Store (Bronze)
RAW_ROOT: str = _cfg.storage.raw_root

# ── Postgres / Supabase (Serving & Ledger) ────────────────────────────────────
DATABASE_URL: str = _cfg.database_url
AIVEN_DATABASE_URL: str = _cfg.aiven_database_url or _cfg.database_url

# ── Prefect work-pools ────────────────────────────────────────────────────────
DERIVATIVES_POOL: str = "derivatives_ingest_pool"
EQUITY_POOL: str = "equity_ingest_pool"

# ── Notifications ─────────────────────────────────────────────────────────────
TELEGRAM_BOT_TOKEN: str = _cfg.notify.telegram_bot_token
TELEGRAM_CHAT_ID: str = _cfg.notify.telegram_chat_id
FUNDAMENTALS_NOTIFY_EMAIL: str = _cfg.notify.fundamentals_notify_email
SMTP_HOST: str = _cfg.notify.smtp_host
SMTP_PORT: int = _cfg.notify.smtp_port
SMTP_USER: str = _cfg.notify.smtp_user
SMTP_PASSWORD: str = _cfg.notify.smtp_password
SMTP_MAIL_FROM: str = _cfg.notify.smtp_mail_from
NOTIFY_RULES: dict[str, list[str]] = _cfg.notify.notify_rules

# ── HTTP Rate Limiting & Session ──────────────────────────────────────────────
HTTP_RATE_LIMIT_PER_S: float = _cfg.http.rate_limit_per_s
HTTP_COOKIE_TTL_S: int = _cfg.http.cookie_ttl_s
HTTP_TIMEOUT_S: float = _cfg.http.timeout_s

# ── BSE Seed Path ─────────────────────────────────────────────────────────────
BSE_EQUITY_SEED_PATH: str = _cfg.bse_equity_seed_path

# ── Security master categories ────────────────────────────────────────────────
SECURITY_CATEGORIES: tuple[str, ...] = (
    "equity_segment", "sme_equity", "etf", "t0_equity",
    "permitted_to_trade", "company_name_changes", "symbol_changes"
)
