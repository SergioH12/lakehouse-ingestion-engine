from __future__ import annotations

from datetime import timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from domain.models.pipeline_result import PipelineResult

_LOG_SCHEMA = StructType(
    [
        StructField("pipeline_id", StringType(), False),
        StructField("dataset", StringType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("status", StringType(), True),
        StructField("records_processed", LongType(), True),
        StructField("execution_time_ms", LongType(), True),
        StructField("error_message", StringType(), True),
    ]
)


class DeltaLogWriter:
    """Appends a single PipelineResult row to the Delta ingestion_logs table.

    saveAsTable creates the table on first write if it does not yet exist.
    mergeSchema allows adding new columns without manual ALTER TABLE.
    """

    def __init__(self, spark: SparkSession, table: str) -> None:
        self._spark = spark
        self._table = table

    def write(self, result: PipelineResult) -> None:
        # Normalize to naive UTC — avoids session-timezone ambiguity
        ts = result.started_at.astimezone(timezone.utc).replace(tzinfo=None)

        row = {
            "pipeline_id": result.pipeline_id,
            "dataset": result.dataset,
            "timestamp": ts,
            "status": result.status.value,
            "records_processed": result.records_processed,
            "execution_time_ms": result.execution_time_ms,
            "error_message": result.error_message or "",
        }

        (
            self._spark.createDataFrame([row], schema=_LOG_SCHEMA)
            .write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(self._table)
        )
