from __future__ import annotations

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from config.models.pipeline_config import PipelineConfig
from domain.interfaces.transformer import Transformer


class ColumnTransformer(Transformer):
    """Applies select → rename → cast in that order.

    Order contract:
      1. select  — uses original source column names
      2. rename  — produces new names; subsequent steps use post-rename names
      3. cast    — uses post-rename names; value is a Spark type string
    """

    def transform(self, df: DataFrame, config: PipelineConfig) -> DataFrame:
        t = config.transformations

        if t.select:
            df = df.select(*t.select)

        for old_name, new_name in t.rename.items():
            if old_name in df.columns:
                df = df.withColumnRenamed(old_name, new_name)

        for col_name, type_str in t.casts.items():
            if col_name in df.columns:
                df = df.withColumn(col_name, F.col(col_name).cast(type_str))

        return df
