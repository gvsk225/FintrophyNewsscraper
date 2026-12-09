"""
src/findata/observability/turso.py
==================================
Turso Cloud SQLite / libSQL HTTP Client for Long-Term Platform Operational Metrics.

Features:
  1. Free Tier Persistence: Stores 6 months of daily execution metrics with zero server cost.
  2. Automatic 180-Day Purge: Sweeps and deletes metrics older than `retention_days`.
  3. Direct HTTP Pipeline API: Uses Turso's `/v2/pipeline` endpoint without requiring native C binaries.
  4. Non-blocking & Resilient: Network delays or errors are suppressed to never interrupt data pipelines.
"""

from __future__ import annotations

import json
import logging
import os
import time
import urllib.error
import urllib.request
from typing import Any

from findata.config.settings import get_config

log = logging.getLogger("findata.observability.turso")


class TursoClient:
    """
    Lightweight, high-performance client for Turso / libSQL SQLite databases over HTTP.
    """

    def __init__(self, database_url: str | None = None, auth_token: str | None = None):
        cfg = get_config().observability
        raw_url = database_url or cfg.turso_database_url or os.getenv("TURSO_DATABASE_URL", "")
        self.auth_token = auth_token or cfg.turso_auth_token or os.getenv("TURSO_AUTH_TOKEN", "")

        # Normalize libsql:// to https:// and ensure /v2/pipeline path
        clean_url = raw_url.strip()
        if clean_url.startswith("libsql://"):
            clean_url = "https://" + clean_url[len("libsql://"):]
        if clean_url.endswith("/"):
            clean_url = clean_url[:-1]
        if not clean_url.endswith("/v2/pipeline"):
            clean_url = f"{clean_url}/v2/pipeline"

        self.endpoint = clean_url
        self._last_purge_time = 0.0

    @property
    def is_configured(self) -> bool:
        return bool(self.endpoint and self.auth_token and "http" in self.endpoint)

    def _format_arg(self, val: Any) -> dict[str, Any]:
        """Converts Python value to Turso libSQL parameter dictionary."""
        if val is None:
            return {"type": "null"}
        elif isinstance(val, bool):
            return {"type": "integer", "value": "1" if val else "0"}
        elif isinstance(val, int):
            return {"type": "integer", "value": str(val)}
        elif isinstance(val, float):
            return {"type": "float", "value": val}
        else:
            return {"type": "text", "value": str(val)}

    def execute_batch(self, statements_and_args: list[tuple[str, list[Any] | None]]) -> bool:
        """Executes a batch of SQL statements inside a single HTTP request."""
        if not self.is_configured:
            return False

        requests = []
        for sql, params in statements_and_args:
            stmt: dict[str, Any] = {"sql": sql.strip()}
            if params:
                stmt["args"] = [self._format_arg(p) for p in params]
            requests.append({"type": "execute", "stmt": stmt})

        payload = json.dumps({"requests": requests}).encode("utf-8")
        headers = {
            "Authorization": f"Bearer {self.auth_token}",
            "Content-Type": "application/json",
            "Connection": "close",
        }
        req = urllib.request.Request(self.endpoint, data=payload, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=8) as resp:
                res = json.loads(resp.read().decode())
                return all(r.get("type") == "ok" for r in res.get("results", []))
        except Exception as e:
            log.debug(f"Turso batch execution error: {e}")
            return False

    def query(self, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        """Executes a SQL query and returns list of dictionaries."""
        if not self.is_configured:
            return []

        stmt: dict[str, Any] = {"sql": sql.strip()}
        if params:
            stmt["args"] = [self._format_arg(p) for p in params]

        payload = json.dumps({"requests": [{"type": "execute", "stmt": stmt}]}).encode("utf-8")
        headers = {
            "Authorization": f"Bearer {self.auth_token}",
            "Content-Type": "application/json",
            "Connection": "close",
        }
        req = urllib.request.Request(self.endpoint, data=payload, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                res = json.loads(resp.read().decode())
                result = res["results"][0]["response"]["result"]
                cols = [c["name"] for c in result["cols"]]
                out = []
                for row in result.get("rows", []):
                    row_dict = {}
                    for col_name, val_obj in zip(cols, row):
                        row_dict[col_name] = val_obj.get("value")
                    out.append(row_dict)
                return out
        except Exception as e:
            log.warning(f"Turso query error: {e}")
            return []

    def init_schema(self) -> bool:
        """Initializes the metrics table and indexing structures in Turso."""
        ddl = [
            (
                """
                CREATE TABLE IF NOT EXISTS pipeline_metrics (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    metric_type TEXT NOT NULL,
                    metric_name TEXT NOT NULL,
                    job_id TEXT,
                    pipeline TEXT,
                    status TEXT,
                    duration_sec REAL,
                    duration_ms REAL,
                    rows INTEGER DEFAULT 0,
                    trade_date TEXT,
                    attempt INTEGER DEFAULT 1,
                    error TEXT,
                    value REAL DEFAULT 0,
                    details_json TEXT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                """,
                None,
            ),
            ("CREATE INDEX IF NOT EXISTS idx_metrics_trade_date ON pipeline_metrics(trade_date);", None),
            ("CREATE INDEX IF NOT EXISTS idx_metrics_job_id ON pipeline_metrics(job_id);", None),
            ("CREATE INDEX IF NOT EXISTS idx_metrics_type ON pipeline_metrics(metric_type);", None),
            ("CREATE INDEX IF NOT EXISTS idx_metrics_created_at ON pipeline_metrics(created_at);", None),
        ]
        return self.execute_batch(ddl)

    def purge_old_metrics(self, retention_days: int = 180) -> bool:
        """Deletes metrics older than retention_days (default: 6 months)."""
        sql = f"DELETE FROM pipeline_metrics WHERE created_at < datetime('now', '-{retention_days} days');"
        return self.execute_batch([(sql, None)])

    def maybe_auto_purge(self, retention_days: int = 180) -> None:
        """Runs auto-purge at most once every 24 hours."""
        now = time.time()
        if now - self._last_purge_time > 86400:
            self._last_purge_time = now
            self.purge_old_metrics(retention_days)


_turso_client: TursoClient | None = None


def get_turso_client() -> TursoClient:
    """Returns singleton Turso client instance."""
    global _turso_client
    if _turso_client is None:
        _turso_client = TursoClient()
    return _turso_client


if __name__ == "__main__":
    client = get_turso_client()
    print(f"Connecting to Turso: {client.endpoint}")
    if client.init_schema():
        print("[OK] Schema verified.")
    rows = client.query("SELECT count(*) as total_metrics FROM pipeline_metrics;")
    print("Metrics count in Turso:", rows)

