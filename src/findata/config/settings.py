"""
src/findata/config/settings.py
==============================
Centralized Configuration Hub for the FinTropy Financial Data Platform.

Inspired by Flask/Spring Boot centralized configuration (`application.yml` / `config.py`).
Provides strongly-typed, environment-variable-backed settings with sensible defaults
for:
  1. Storage & Catalogs (Iceberg, MinIO, Lakekeeper, Parquet, Raw Bronze)
  2. Database & State Ledger (Postgres / Supabase)
  3. HTTP Scraping & Rate Limits (TokenBucket pacing, timeouts, session TTLs)
  4. NSE / BSE Source Endpoints (Base URLs, Warm-up routes, static files)
  5. Observability & OpenObserve / OTel (Log levels, OpenObserve stream ingestion)
  6. Notifications (Telegram, SMTP Email, Routing Rules)
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from dotenv import load_dotenv

# Load local .env if present
load_dotenv()


def _is_docker() -> bool:
    """Detects whether running inside a Docker container environment."""
    return os.path.exists("/.dockerenv")


def _get_bool(key: str, default: bool = False) -> bool:
    val = os.getenv(key)
    if val is None:
        return default
    return val.strip().lower() in ("1", "true", "yes", "on")


def _get_int(key: str, default: int) -> int:
    val = os.getenv(key)
    if val is None or not val.strip():
        return default
    try:
        return int(val.strip())
    except ValueError:
        return default


def _get_float(key: str, default: float) -> float:
    val = os.getenv(key)
    if val is None or not val.strip():
        return default
    try:
        return float(val.strip())
    except ValueError:
        return default


@dataclass
class HttpSettings:
    """
    Centralized HTTP client and rate-limiting configuration.
    Adjust request pacing (e.g. 2 req/s), timeouts, and cookie rotation in one place.
    """
    rate_limit_per_s: float = field(
        default_factory=lambda: _get_float("HTTP_RATE_LIMIT_PER_S", 2.0)
    )
    cookie_ttl_s: int = field(
        default_factory=lambda: _get_int("HTTP_COOKIE_TTL_S", 240)  # 4 minutes session renewal
    )
    timeout_s: float = field(
        default_factory=lambda: _get_float("HTTP_TIMEOUT_S", 25.0)
    )
    max_retries: int = field(
        default_factory=lambda: _get_int("HTTP_MAX_RETRIES", 3)
    )
    retry_delay_s: float = field(
        default_factory=lambda: _get_float("HTTP_RETRY_DELAY_S", 5.0)
    )
    user_agent: str = field(
        default_factory=lambda: os.getenv(
            "HTTP_USER_AGENT",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/128.0 Safari/537.36",
        )
    )


@dataclass
class NseEndpointsSettings:
    """
    NSE Source URLs and Warmup routes.
    Avoids hardcoding raw URLs across individual job scripts.
    """
    base_url: str = field(
        default_factory=lambda: os.getenv("NSE_BASE_URL", "https://www.nseindia.com")
    )
    securities_available_url: str = field(
        default_factory=lambda: os.getenv(
            "NSE_SECURITIES_AVAILABLE_URL",
            "https://www.nseindia.com/static/market-data/securities-available-for-trading",
        )
    )
    # Warmup URLs hit sequentially during session initialization to acquire valid Akamai cookies
    warmup_paths: list[str] = field(
        default_factory=lambda: [
            "/reports-indices-fii-dii-trading-activity",
            "/market-data/live-equity-market",
            "/",
        ]
    )


@dataclass
class StorageSettings:
    """
    Lakehouse storage, PyIceberg catalogs, and object store configuration.
    """
    primary: str = field(default_factory=lambda: os.getenv("STORAGE_PRIMARY", "parquet"))
    parquet_root: str = field(default_factory=lambda: os.getenv("PARQUET_ROOT", "./data"))
    raw_root: str = field(default_factory=lambda: os.getenv("RAW_ROOT", "./data/raw"))

    # Catalog & S3
    default_host: str = "minio" if _is_docker() else "localhost"
    default_lk: str = "lakekeeper" if _is_docker() else "localhost"

    catalog_type: str = field(default_factory=lambda: os.getenv("ICEBERG_CATALOG_TYPE", "rest"))
    catalog_uri: str = field(
        default_factory=lambda: os.getenv(
            "ICEBERG_CATALOG_URI",
            f"http://{'lakekeeper' if _is_docker() else 'localhost'}:8181/catalog",
        )
    )
    warehouse_name: str = field(default_factory=lambda: os.getenv("ICEBERG_WAREHOUSE_NAME", "fintropy"))
    bse_warehouse_name: str = field(default_factory=lambda: os.getenv("ICEBERG_BSE_WAREHOUSE_NAME", "fintropy-bsedata"))

    s3_endpoint: str = field(
        default_factory=lambda: os.getenv(
            "ICEBERG_S3_ENDPOINT",
            f"http://{'minio' if _is_docker() else 'localhost'}:9000",
        )
    )
    s3_region: str = field(default_factory=lambda: os.getenv("ICEBERG_S3_REGION", "us-east-1"))
    s3_access_key_id: str = field(
        default_factory=lambda: os.getenv("ICEBERG_S3_ACCESS_KEY_ID", os.getenv("MINIO_ROOT_USER", ""))
    )
    s3_secret_access_key: str = field(
        default_factory=lambda: os.getenv("ICEBERG_S3_SECRET_ACCESS_KEY", os.getenv("MINIO_ROOT_PASSWORD", ""))
    )


@dataclass
class ObservabilitySettings:
    """
    Logging, OpenObserve (O2), and OpenTelemetry (OTel) configuration.
    Allows streaming scraping and execution logs directly to OpenObserve without disk clutter.
    """
    env: str = field(default_factory=lambda: os.getenv("APP_ENV", "dev"))
    log_level: str = field(default_factory=lambda: os.getenv("LOG_LEVEL", "INFO"))
    log_dir: Path | None = field(
        default_factory=lambda: Path(os.getenv("LOG_DIR", "./logs"))
    )
    # Master switch for local file logging. Set to False if OpenObserve handles everything
    log_to_file: bool = field(
        default_factory=lambda: _get_bool("LOG_TO_FILE", True)
    )
    # Automatic deletion of local log files older than N days (default 7 days)
    log_retention_days: int = field(
        default_factory=lambda: _get_int("LOG_RETENTION_DAYS", 7)
    )

    # OpenObserve (O2) / OTel HTTP log streaming toggle
    openobserve_enabled: bool = field(
        default_factory=lambda: _get_bool("OPENOBSERVE_ENABLED", False)
    )
    openobserve_endpoint: str = field(
        default_factory=lambda: os.getenv("OPENOBSERVE_ENDPOINT", "http://localhost:5080/api/default/findata_logs/_json")
    )
    openobserve_stream: str = field(
        default_factory=lambda: os.getenv("OPENOBSERVE_STREAM", "findata_logs")
    )
    openobserve_metrics_stream: str = field(
        default_factory=lambda: os.getenv("OPENOBSERVE_METRICS_STREAM", "findata_metrics")
    )
    openobserve_metrics_endpoint: str = field(
        default_factory=lambda: os.getenv("OPENOBSERVE_METRICS_ENDPOINT", "")
    )
    openobserve_user: str = field(
        default_factory=lambda: os.getenv("OPENOBSERVE_USER", "")
    )
    openobserve_password: str = field(
        default_factory=lambda: os.getenv("OPENOBSERVE_PASSWORD", "")
    )
    # Minimum level forwarded to OpenObserve: "INFO", "WARNING", or "ERROR"
    openobserve_min_level: str = field(
        default_factory=lambda: os.getenv("OPENOBSERVE_MIN_LEVEL", "WARNING")
    )

    # Edge Agent Buffering: Ultra-low RAM queue + Local Disk Buffer with 7-day retention
    metrics_disk_buffer_enabled: bool = field(
        default_factory=lambda: _get_bool("METRICS_DISK_BUFFER_ENABLED", True)
    )
    metrics_buffer_dir: Path | None = field(
        default_factory=lambda: Path(os.getenv("METRICS_BUFFER_DIR", "./logs/buffer"))
    )
    metrics_retention_days: int = field(
        default_factory=lambda: _get_int("METRICS_RETENTION_DAYS", 7)
    )

    # Turso Cloud SQLite Fallback (Disaster recovery persistence if local disk fails / SD card read-only)
    turso_metrics_enabled: bool = field(
        default_factory=lambda: _get_bool("TURSO_METRICS_ENABLED", False)
    )
    turso_database_url: str = field(
        default_factory=lambda: os.getenv("TURSO_DATABASE_URL", "")
    )
    turso_auth_token: str = field(
        default_factory=lambda: os.getenv("TURSO_AUTH_TOKEN", "")
    )
    turso_retention_days: int = field(
        default_factory=lambda: _get_int("TURSO_RETENTION_DAYS", 180)
    )


@dataclass
class NotificationSettings:
    """
    Event notification routing and SMTP / Telegram configurations.
    """
    telegram_bot_token: str = field(default_factory=lambda: os.getenv("TELEGRAM_BOT_TOKEN", ""))
    telegram_chat_id: str = field(default_factory=lambda: os.getenv("TELEGRAM_CHAT_ID", ""))
    telegram_news_chat_id: str = field(default_factory=lambda: os.getenv("TELEGRAM_NEWS_CHAT_ID", os.getenv("TELEGRAM_CHAT_ID", "")))
    fundamentals_notify_email: str = field(
        default_factory=lambda: os.getenv("FUNDAMENTALS_NOTIFY_EMAIL", "")
    )
    smtp_host: str = field(default_factory=lambda: os.getenv("SMTP_HOST", "smtp.gmail.com"))
    smtp_port: int = field(default_factory=lambda: _get_int("SMTP_PORT", 587))
    smtp_user: str = field(default_factory=lambda: os.getenv("SMTP_USER", ""))
    smtp_password: str = field(default_factory=lambda: os.getenv("SMTP_PASSWORD", ""))
    smtp_mail_from: str = field(
        default_factory=lambda: os.getenv("SMTP_MAIL_FROM", os.getenv("SMTP_USER", ""))
    )

    # Default event routing matrix (can also be overridden via config/jobs.yaml)
    notify_rules: dict[str, list[str]] = field(
        default_factory=lambda: {
            "JOB_FAILED": ["telegram", "email"],
            "DATA_LATE": ["telegram"],
            "DQ_WARNING": ["telegram"],
            "RECOVERED": ["telegram"],
            "SUCCESS": ["telegram", "email"],
        }
    )


@dataclass
class MotherDuckSettings:
    """
    MotherDuck cloud data warehouse settings (Serverless DuckDB).
    Uses service account tokens and handles sync + retention.
    """
    token: str = field(
        default_factory=lambda: os.getenv("MOTHERDUCK_TOKEN", "")
    )
    database: str = field(
        default_factory=lambda: os.getenv("MOTHERDUCK_DATABASE", "my_db")
    )


@dataclass
class NewsSettings:
    """
    News pipeline and scraping configuration.
    Runs every 15 minutes locally into SQLite fintropy_news.db.
    Syncs to MotherDuck every 1 hour in lightweight batches.
    7 days retention locally and in MotherDuck.
    """
    scrape_interval_minutes: int = field(
        default_factory=lambda: _get_int("NEWS_SCRAPE_INTERVAL_MINUTES", 15)
    )
    sync_interval_hours: int = field(
        default_factory=lambda: _get_int("NEWS_SYNC_INTERVAL_HOURS", 1)
    )
    retention_days: int = field(
        default_factory=lambda: _get_int("NEWS_RETENTION_DAYS", 7)
    )
    local_db_path: Path = field(
        default_factory=lambda: Path(
            os.getenv(
                "NEWS_DB_PATH",
                str(Path(__file__).resolve().parent.parent.parent.parent / "data" / "news" / "fintropy_news.db"),
            )
        )
    )


@dataclass
class Config:
    """
    Master Config Container.
    Singleton pattern access via `get_config()`.
    """
    flow_owner: str = "suresh"
    timezone: str = "Asia/Kolkata"
    default_retries: int = 2
    default_retry_delay_s: int = 300

    database_url: str = field(
        default_factory=lambda: os.getenv("DATABASE_URL", os.getenv("SUPABASE_POSTGRES_DSN", ""))
    )
    aiven_database_url: str = field(
        default_factory=lambda: os.getenv("AIVEN_DATABASE_URL", "")
    )

    # Seed Paths
    bse_equity_seed_path: str = field(
        default_factory=lambda: os.getenv(
            "BSE_EQUITY_SEED_PATH",
            str(Path(__file__).resolve().parent.parent / "data" / "bse" / "Equity.csv"),
        )
    )

    # Sub-configurations
    http: HttpSettings = field(default_factory=HttpSettings)
    nse: NseEndpointsSettings = field(default_factory=NseEndpointsSettings)
    storage: StorageSettings = field(default_factory=StorageSettings)
    observability: ObservabilitySettings = field(default_factory=ObservabilitySettings)
    notify: NotificationSettings = field(default_factory=NotificationSettings)
    motherduck: MotherDuckSettings = field(default_factory=MotherDuckSettings)
    news: NewsSettings = field(default_factory=NewsSettings)


# Singleton instance
_config_instance: Config | None = None


def get_config() -> Config:
    """Returns the singleton Config instance."""
    global _config_instance
    if _config_instance is None:
        _config_instance = Config()
    return _config_instance


def reload_config() -> Config:
    """Reloads the configuration from the latest environment variables."""
    global _config_instance
    _config_instance = Config()
    return _config_instance

