from __future__ import annotations

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from config.models.pipeline_config import PipelineConfig
from domain.interfaces.transformer import Transformer


class FilterTransformer(Transformer):
    """Applies SQL filter expressions from config sequentially (AND semantics)."""

    def transform(self, df: DataFrame, config: PipelineConfig) -> DataFrame:
        for expr in config.transformations.filters:
            df = df.filter(F.expr(expr))
        return df
