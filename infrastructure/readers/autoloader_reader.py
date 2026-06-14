from __future__ import annotations

from typing import cast

from pyspark.sql import DataFrame, SparkSession

from config.models.pipeline_config import PipelineConfig
from config.models.source_config import AutoloaderSourceConfig
from domain.interfaces.reader import Reader
from utils.schema_utils import schema_config_to_spark_schema


class AutoloaderReader(Reader):
    """Reads from ADLS via Spark CloudFiles (JSON, PARQUET, binaryFile).

    Applies explicit schema when configured; otherwise delegates schema
    inference / evolution to the cloudFiles options (inferColumnTypes, schemaLocation).
    """

    def read(self, spark: SparkSession, config: PipelineConfig) -> DataFrame:
        source = cast(AutoloaderSourceConfig, config.source)

        reader = spark.readStream.format("cloudFiles").options(**source.options)

        if source.spark_schema is not None:
            reader = reader.schema(schema_config_to_spark_schema(source.spark_schema))

        return reader.load(source.path)
