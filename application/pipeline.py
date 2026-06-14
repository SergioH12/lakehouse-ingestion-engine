from __future__ import annotations

from datetime import datetime, timezone
from typing import Callable

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQuery

from config.models.pipeline_config import PipelineConfig
from domain.interfaces.logger import PipelineLogger
from domain.interfaces.reader import Reader
from domain.interfaces.transformer import Transformer
from domain.interfaces.writer import Writer
from domain.models.pipeline_result import PipelineResult, PipelineStatus


class Pipeline:
    """Orchestrates a single ingestion run: read → transform → write → await.

    record_counter: optional callable injected by main.py when MetricsCollector
    is active. Falls back to recentProgress sum (accurate up to 100 micro-batches).

    Returns PipelineResult regardless of outcome. Re-raises any exception after
    recording FAILED status so RetryHandler can decide whether to retry.
    """

    def __init__(
        self,
        config: PipelineConfig,
        reader: Reader,
        transformer: Transformer,
        writer: Writer,
        logger: PipelineLogger,
        record_counter: Callable[[StreamingQuery], int] | None = None,
    ) -> None:
        self._config = config
        self._reader = reader
        self._transformer = transformer
        self._writer = writer
        self._logger = logger
        self._record_counter = record_counter

    # ------------------------------------------------------------------
    # public
    # ------------------------------------------------------------------

    def run(self, spark: SparkSession) -> PipelineResult:
        started_at = datetime.now(timezone.utc)

        self._logger.info(
            "Pipeline starting",
            pipeline_id=self._config.pipeline_id,
            dataset=self._config.dataset,
            source_type=self._config.source.type,
            trigger=self._config.source.streaming.trigger,
            sink=self._config.sink.full_table_name,
        )

        try:
            df = self._reader.read(spark, self._config)
            df = self._transformer.transform(df, self._config)
            query = self._writer.write(df, self._config)
            query.awaitTermination()

            records = self._resolve_record_count(query)
            result = PipelineResult(
                pipeline_id=self._config.pipeline_id,
                dataset=self._config.dataset,
                status=PipelineStatus.SUCCESS,
                started_at=started_at,
                finished_at=datetime.now(timezone.utc),
                records_processed=records,
            )
            self._logger.info(
                "Pipeline completed",
                pipeline_id=self._config.pipeline_id,
                records_processed=records,
                execution_time_ms=result.execution_time_ms,
            )
            self._logger.persist_result(result)
            return result

        except Exception as exc:
            result = PipelineResult(
                pipeline_id=self._config.pipeline_id,
                dataset=self._config.dataset,
                status=PipelineStatus.FAILED,
                started_at=started_at,
                finished_at=datetime.now(timezone.utc),
                error_message=str(exc),
            )
            self._logger.error(
                "Pipeline failed",
                error=exc,
                pipeline_id=self._config.pipeline_id,
                execution_time_ms=result.execution_time_ms,
            )
            self._logger.persist_result(result)
            raise

    # ------------------------------------------------------------------
    # internals
    # ------------------------------------------------------------------

    def _resolve_record_count(self, query: StreamingQuery) -> int:
        if self._record_counter is not None:
            return self._record_counter(query)
        # Fallback: sum recentProgress (accurate for ≤ numRecentProgressUpdates batches)
        if not query.recentProgress:
            return 0
        return sum(int(p.get("numInputRows", 0)) for p in query.recentProgress)
