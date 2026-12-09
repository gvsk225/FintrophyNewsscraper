"""
src/findata/common/app_metadata.py
==================================
Database-backed Dynamic Workflow Configuration & State Management Service.

Integrates with `public.workflow_config_metadata` in PostgreSQL:
  - Dynamically controls pipeline schedules, batch sizes, and anti-bot rules.
  - Enforces weekly / fortnightly single-run execution rules without hardcoded cron hacks.
  - Preserves cycle state across runs (e.g., current cycle ID, completed company offsets).
"""

from __future__ import annotations

import json
from datetime import datetime, timezone, timedelta
from typing import Any
import psycopg2
from psycopg2.extras import Json

from findata.config.constants import AIVEN_DATABASE_URL, DATABASE_URL
from findata.observability.logging import get_logger

log = get_logger("findata.app_metadata")


class AppMetadataService:
    """
    Manages workflow state and configuration stored in `public.workflow_config_metadata`.
    """

    def __init__(self, db_url: str | None = None) -> None:
        self.db_url = db_url or AIVEN_DATABASE_URL or DATABASE_URL

    def _get_conn(self):
        if not self.db_url:
            raise RuntimeError("DATABASE_URL is not set. Cannot access workflow_config_metadata.")
        return psycopg2.connect(self.db_url)

    def get_metadata(self, pipeline_key: str) -> dict[str, Any] | None:
        """
        Retrieves config_json and state_json for the specified pipeline.
        """
        try:
            with self._get_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT id, pipeline_key, current_cycle_id, config_json, state_json, updated_at
                        FROM public.workflow_config_metadata
                        WHERE pipeline_key = %s;
                        """,
                        (pipeline_key,),
                    )
                    row = cur.fetchone()
                    if not row:
                        return None
                    return {
                        "id": row[0],
                        "pipeline_key": row[1],
                        "current_cycle_id": row[2],
                        "config_json": row[3] if isinstance(row[3], dict) else json.loads(row[3] or "{}"),
                        "state_json": row[4] if isinstance(row[4], dict) else json.loads(row[4] or "{}"),
                        "updated_at": row[5],
                    }
        except Exception as e:
            log.warning("app_metadata.get_failed", pipeline=pipeline_key, error=str(e))
            return None

    def ensure_pipeline_registered(
        self,
        pipeline_key: str,
        default_config: dict[str, Any] | None = None,
        default_state: dict[str, Any] | None = None,
    ) -> None:
        """
        Registers the pipeline in workflow_config_metadata if it does not already exist.
        """
        try:
            with self._get_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO public.workflow_config_metadata (pipeline_key, config_json, state_json)
                        VALUES (%s, %s, %s)
                        ON CONFLICT (pipeline_key) DO NOTHING;
                        """,
                        (
                            pipeline_key,
                            Json(default_config or {}),
                            Json(default_state or {}),
                        ),
                    )
                conn.commit()
        except Exception as e:
            log.warning("app_metadata.ensure_registered_failed", pipeline=pipeline_key, error=str(e))

    def update_state(
        self,
        pipeline_key: str,
        state_updates: dict[str, Any],
        current_cycle_id: int | None = None,
    ) -> None:
        """
        Atomically merges key-value pairs into `state_json` and updates `updated_at`.
        """
        try:
            with self._get_conn() as conn:
                with conn.cursor() as cur:
                    if current_cycle_id is not None:
                        cur.execute(
                            """
                            UPDATE public.workflow_config_metadata
                            SET state_json = COALESCE(state_json, '{}'::jsonb) || %s::jsonb,
                                current_cycle_id = %s,
                                updated_at = now()
                            WHERE pipeline_key = %s;
                            """,
                            (Json(state_updates), current_cycle_id, pipeline_key),
                        )
                    else:
                        cur.execute(
                            """
                            UPDATE public.workflow_config_metadata
                            SET state_json = COALESCE(state_json, '{}'::jsonb) || %s::jsonb,
                                updated_at = now()
                            WHERE pipeline_key = %s;
                            """,
                            (Json(state_updates), pipeline_key),
                        )
                conn.commit()
                log.info("app_metadata.state_updated", pipeline=pipeline_key, keys=list(state_updates.keys()))
        except Exception as e:
            log.error("app_metadata.update_state_failed", pipeline=pipeline_key, error=str(e))

    def should_run_interval(
        self,
        pipeline_key: str,
        interval: str = "weekly",
        min_days_between_runs: int = 6,
    ) -> tuple[bool, str]:
        """
        Rule evaluator to enforce weekly, fortnightly, or custom interval checks.
        Prevents redundant runs in the same calendar week/fortnight.

        Returns:
          (should_run: bool, reason: str)
        """
        meta = self.get_metadata(pipeline_key)
        if not meta:
            return True, "no_prior_execution_record"

        state = meta.get("state_json", {})
        last_run_str = state.get("last_run_timestamp") or state.get("last_run_at")
        if not last_run_str:
            return True, "initial_run_no_timestamp"

        try:
            last_run = datetime.fromisoformat(str(last_run_str).replace("Z", "+00:00"))
        except Exception:
            return True, "timestamp_parse_fallback"

        now = datetime.now(timezone.utc)
        elapsed_days = (now - last_run).total_seconds() / 86400.0

        if interval == "weekly":
            # Check calendar week (ISO year & week number)
            now_iso = now.isocalendar()
            last_iso = last_run.isocalendar()
            if (now_iso.year == last_iso.year and now_iso.week == last_iso.week) and elapsed_days < min_days_between_runs:
                return False, f"already_executed_this_week (elapsed={elapsed_days:.1f}d, min={min_days_between_runs}d)"
            return True, f"due_for_weekly_run (elapsed={elapsed_days:.1f}d)"

        elif interval == "fortnightly":
            # Check 14-day window
            if elapsed_days < min_days_between_runs:
                return False, f"already_executed_this_fortnight (elapsed={elapsed_days:.1f}d, min={min_days_between_runs}d)"
            return True, f"due_for_fortnightly_run (elapsed={elapsed_days:.1f}d)"

        return True, "default_eligible"

    def record_run_completion(self, pipeline_key: str, run_metrics: dict[str, Any] | None = None) -> None:
        """
        Records completion of a pipeline run, updating last_run_timestamp, cycle, and execution metrics.
        """
        now_iso = datetime.now(timezone.utc).isoformat()
        state_updates = {
            "last_run_timestamp": now_iso,
            "last_run_status": "success",
            **(run_metrics or {}),
        }
        self.update_state(pipeline_key, state_updates)

