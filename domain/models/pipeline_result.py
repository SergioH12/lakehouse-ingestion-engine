from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any


class PipelineStatus(str, Enum):
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    PARTIAL = "PARTIAL"  # completed with non-fatal DQ drops


@dataclass
class PipelineResult:
    pipeline_id: str
    dataset: str
    status: PipelineStatus
    started_at: datetime
    finished_at: datetime
    records_processed: int = 0
    error_message: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def execution_time_ms(self) -> int:
        return int((self.finished_at - self.started_at).total_seconds() * 1000)

    def to_log_dict(self) -> dict[str, Any]:
        return {
            "pipeline_id": self.pipeline_id,
            "dataset": self.dataset,
            "timestamp": self.started_at.isoformat(),
            "status": self.status.value,
            "records_processed": self.records_processed,
            "execution_time_ms": self.execution_time_ms,
            "error_message": self.error_message or "",
        }
