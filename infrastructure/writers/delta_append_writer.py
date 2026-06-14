from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery

from config.models.pipeline_config import PipelineConfig
from domain.interfaces.logger import PipelineLogger
from infrastructure.writers.base_delta_writer import BaseDeltaWriter


class DeltaAppendWriter(BaseDeltaWriter):
    """Streaming append writer for Delta Lake via foreachBatch.

    Uses foreachBatch (instead of native writeStream) so DQ enforcement,
    partition pruning, and mergeSchema are applied per micro-batch uniformly
    across both availableNow and processingTime triggers.
    """

    def __init__(self, logger: PipelineLogger | None = None) -> None:
        super().__init__(logger)

    def write(self, df: DataFrame, config: PipelineConfig) -> StreamingQuery:
        def _write_batch(batch_df: DataFrame, batch_id: int) -> None:
            clean_df = self._enforce_dq(batch_df, config)
            self._base_delta_writer(clean_df, config).saveAsTable(
                config.sink.full_table_name
            )

        return (
            df.writeStream.foreachBatch(_write_batch)
            .option("checkpointLocation", config.source.streaming.checkpoint_location)
            .trigger(**self._trigger_options(config))
            .start()
        )
