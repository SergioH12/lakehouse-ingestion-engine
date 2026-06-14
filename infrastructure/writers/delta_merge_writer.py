from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from config.models.pipeline_config import PipelineConfig
from domain.interfaces.logger import PipelineLogger
from infrastructure.writers.base_delta_writer import BaseDeltaWriter


class DeltaMergeWriter(BaseDeltaWriter):
    """Upsert writer using Delta MERGE INTO via foreachBatch.

    First batch: creates the table via append if it does not yet exist.
    Subsequent batches: MERGE with whenMatchedUpdateAll / whenNotMatchedInsertAll.

    The table-exists flag avoids a catalog call on every micro-batch after
    the table is confirmed to be live.
    """

    def __init__(self, logger: PipelineLogger | None = None) -> None:
        super().__init__(logger)
        self._table_confirmed = False

    def write(self, df: DataFrame, config: PipelineConfig) -> StreamingQuery:
        def _write_batch(batch_df: DataFrame, batch_id: int) -> None:
            clean_df = self._enforce_dq(batch_df, config)
            spark = clean_df.sparkSession

            if not self._table_confirmed:
                if not spark.catalog.tableExists(config.sink.full_table_name):
                    self._base_delta_writer(clean_df, config).saveAsTable(
                        config.sink.full_table_name
                    )
                    self._table_confirmed = True
                    return
                self._table_confirmed = True

            self._do_merge(clean_df, config, spark)

        return (
            df.writeStream.foreachBatch(_write_batch)
            .option("checkpointLocation", config.source.streaming.checkpoint_location)
            .trigger(**self._trigger_options(config))
            .start()
        )

    @staticmethod
    def _do_merge(
        batch_df: DataFrame, config: PipelineConfig, spark: SparkSession
    ) -> None:
        delta_table = DeltaTable.forName(spark, config.sink.full_table_name)

        merge_condition = " AND ".join(
            f"target.{key} = source.{key}" for key in config.sink.merge.keys
        )

        (
            delta_table.alias("target")
            .merge(batch_df.alias("source"), merge_condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
