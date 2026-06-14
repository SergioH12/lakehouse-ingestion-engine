from __future__ import annotations

from enum import Enum

from pydantic import BaseModel, ConfigDict, Field


class LogLevel(str, Enum):
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"


class LoggingConfig(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    level: LogLevel = LogLevel.INFO
    table: str = "main.monitoring.ingestion_logs"


class RetryPolicyConfig(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    max_retries: int = Field(default=3, ge=0)
    backoff_seconds: int = Field(default=10, ge=1)
