from dataclasses import dataclass, field
from datetime import date
from enum import StrEnum
from typing import Any, Protocol

class EventType(StrEnum):
    """Enumerate notification categories."""

    JOB_FAILED = "JOB_FAILED"
    DATA_LATE = "DATA_LATE"
    DQ_WARNING = "DQ_WARNING"
    RECOVERED = "RECOVERED"
    SUCCESS = "SUCCESS"
    DAILY_DIGEST = "DAILY_DIGEST"
    PLATFORM_DOWN = "PLATFORM_DOWN"

@dataclass(frozen=True)
class Event:
    """Carry event type, job, date, run, error and additional fields to notification routing."""

    type: EventType
    job_id: str
    trade_date: date | None
    run_id: str
    error: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def dedup_key(self) -> str:
        return f"{self.type}:{self.job_id}:{self.trade_date}"

class Notifier(Protocol):
    """Describe a delivery channel’s common sending interface."""

    name: str
    def send(self, subject: str, body: str) -> None: ...
