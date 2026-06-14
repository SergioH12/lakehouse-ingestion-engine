from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, TYPE_CHECKING

if TYPE_CHECKING:
    from domain.models.pipeline_result import PipelineResult


class PipelineLogger(ABC):
    """Structured logger contract for pipeline execution."""

    @abstractmethod
    def info(self, message: str, **context: Any) -> None: ...

    @abstractmethod
    def warning(self, message: str, **context: Any) -> None: ...

    @abstractmethod
    def error(
        self, message: str, error: Exception | None = None, **context: Any
    ) -> None: ...

    @abstractmethod
    def persist_result(self, result: PipelineResult) -> None:
        """Write structured result row to main.monitoring.ingestion_logs."""
        ...
