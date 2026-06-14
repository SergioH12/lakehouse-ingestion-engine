from __future__ import annotations

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from config.models.pipeline_config import PipelineConfig
from config.models.source_config import AutoloaderSourceConfig
from domain.interfaces.transformer import Transformer


class SchemaTransformer(Transformer):
    """Enforces declared source schema types after read.

    Noop when source has no explicit schema or source type is Event Hubs
    (Event Hubs schema is enforced by the AVRO deserializer in EventHubsReader).
    """

    def transform(self, df: DataFrame, config: PipelineConfig) -> DataFrame:
        if not isinstance(config.source, AutoloaderSourceConfig):
            return df

        schema_config = config.source.spark_schema
        if schema_config is None:
            return df

        for field in schema_config.fields:
            if field.name in df.columns:
                df = df.withColumn(field.name, F.col(field.name).cast(field.type))

        return df
