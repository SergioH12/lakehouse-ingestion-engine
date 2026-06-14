from __future__ import annotations

from typing import Any, TYPE_CHECKING

import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery

from config.models.pipeline_config import PipelineConfig
from domain.interfaces.logger import PipelineLogger
from domain.interfaces.writer import Writer

if TYPE_CHECKING:
    pass


class BaseDeltaWriter(Writer):
    """Shared logic for Delta writers: DQ enforcement, trigger resolution, DQ cleanup."""

    def __init__(self, logger: PipelineLogger | None = None) -> None:
        self._logger = logger

    # ------------------------------------------------------------------
    # subclass interface
    # ------------------------------------------------------------------

    def write(self, df: DataFrame, config: PipelineConfig) -> StreamingQuery:
        raise NotImplementedError

    # ------------------------------------------------------------------
    # helpers used by concrete writers inside foreachBatch
    # ------------------------------------------------------------------

    def _enforce_dq(self, batch_df: DataFrame, config: PipelineConfig) -> DataFrame:
        """Check FAIL markers, log WARN counts, strip all _dq_* columns.

        Called inside foreachBatch where count() is safe on a static micro-batch.
        """
        fail_cols = [c for c in batch_df.columns if c.startswith("_dq_fail_")]
        for col_name in fail_cols:
            count = batch_df.filter(F.col(col_name) == True).count()  # noqa: E712
            if count > 0:
                exp_name = col_name.removeprefix("_dq_fail_")
                raise RuntimeError(
                    f"DQ FAIL [{config.pipeline_id}] expectation '{exp_name}': "
                    f"{count} violating rows in batch"
                )

        warn_cols = [c for c in batch_df.columns if c.startswith("_dq_warn_")]
        for col_name in warn_cols:
            count = batch_df.filter(F.col(col_name) == True).count()  # noqa: E712
            if count > 0 and self._logger is not None:
                exp_name = col_name.removeprefix("_dq_warn_")
                self._logger.warning(
                    f"DQ WARN expectation '{exp_name}': {count} violating rows",
                    pipeline_id=config.pipeline_id,
                    dataset=config.dataset,
                )

        dq_cols = [c for c in batch_df.columns if c.startswith("_dq_")]
        return batch_df.drop(*dq_cols) if dq_cols else batch_df

    @staticmethod
    def _trigger_options(config: PipelineConfig) -> dict[str, Any]:
        streaming = config.source.streaming  # both source types expose .streaming
        if streaming.trigger == "availableNow":
            return {"availableNow": True}
        return {"processingTime": streaming.processing_time}

    @staticmethod
    def _base_delta_writer(df: DataFrame, config: PipelineConfig):
        """Returns a DataFrameWriter pre-configured for Delta append."""
        writer = df.write.format("delta").mode("append").option("mergeSchema", "true")
        if config.sink.partition_by:
            writer = writer.partitionBy(*config.sink.partition_by)
        if config.sink.path:
            writer = writer.option("path", config.sink.path)
        return writer
