from __future__ import annotations

from typing import Any

from pyspark.sql import SparkSession

from domain.interfaces.logger import PipelineLogger
from domain.models.pipeline_result import PipelineResult
from observability.delta_log_writer import DeltaLogWriter
from observability.stdout_logger import StdoutLogger


class StructuredLogger(PipelineLogger):
    """Composite logger: stdout (always) + Delta ingestion_logs (persist_result).

    Delta write failures in persist_result are caught and logged to stdout so
    an observability failure never masks a pipeline result or exception.
    """

    def __init__(
        self,
        pipeline_id: str,
        level: str,
        spark: SparkSession,
        log_table: str,
    ) -> None:
        self._stdout = StdoutLogger(pipeline_id, level)
        self._delta = DeltaLogWriter(spark, log_table)

    # ------------------------------------------------------------------
    # PipelineLogger contract
    # ------------------------------------------------------------------

    def info(self, message: str, **context: Any) -> None:
        self._stdout.info(message, **context)

    def warning(self, message: str, **context: Any) -> None:
        self._stdout.warning(message, **context)

    def error(
        self, message: str, error: Exception | None = None, **context: Any
    ) -> None:
        self._stdout.error(message, error=error, **context)

    def persist_result(self, result: PipelineResult) -> None:
        self._stdout.persist_result(result)
        try:
            self._delta.write(result)
        except Exception as exc:
            self._stdout.error(
                "Failed to persist PipelineResult to Delta ingestion_logs",
                error=exc,
                table=self._delta._table,
            )
