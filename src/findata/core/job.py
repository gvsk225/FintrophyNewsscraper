from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any


@dataclass
class RawPayload:
    """Keep source bytes with their name, URL and media type."""

    name: str
    content: bytes
    source_url: str = ""
    media_type: str = "application/octet-stream"


@dataclass
class JobContext:
    """Carry the effective date, services, parameters and mutable details across stages."""

    run_id: str = ""
    job_id: str = ""
    trade_date: date | None = None
    log: Any = None
    http: Any = None
    store: Any = None
    raw: Any = None
    params: dict = field(default_factory=dict)
    detail: dict[str, Any] = field(default_factory=dict)


@dataclass
class JobResult:
    """Carry run identity, effective date, status, committed rows and diagnostics."""

    status: str = "pending"
    rows_written: int = 0
    warnings: list[str] = field(default_factory=list)
    error: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    detail: dict[str, Any] = field(default_factory=dict)
    job_id: str = ""
    run_id: str = ""
    trade_date: date | None = None

    @property
    def duration_sec(self) -> float:
        if self.started_at is None or self.finished_at is None:
            return 0.0
        return round((self.finished_at - self.started_at).total_seconds(), 2)

    def as_step(self) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "run_id": self.run_id,
            "trade_date": str(self.trade_date) if self.trade_date else None,
            "status": self.status,
            "rows_written": self.rows_written,
            "duration_sec": self.duration_sec,
            "error": self.error,
            "detail": self.detail,
        }


class Job(ABC):
    """Define extract and transform plus a default load that counts records."""

    id: str
    table: str

    @abstractmethod
    def extract(self, ctx: JobContext) -> Any:
        pass

    @abstractmethod
    def transform(self, ctx: JobContext, raw: Any) -> Any:
        pass

    def load(self, ctx: JobContext, df: Any) -> int | dict[str, Any]:
        return len(df) if hasattr(df, "__len__") else 0
