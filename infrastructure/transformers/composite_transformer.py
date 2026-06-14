from __future__ import annotations

from pyspark.sql import DataFrame

from config.models.pipeline_config import PipelineConfig
from domain.interfaces.transformer import Transformer


class CompositeTransformer(Transformer):
    """Chains multiple Transformer steps in order.

    Default pipeline built by PipelineFactory:
      SchemaTransformer → ColumnTransformer → FilterTransformer → DQTransformer
    """

    def __init__(self, steps: list[Transformer]) -> None:
        self._steps = steps

    def transform(self, df: DataFrame, config: PipelineConfig) -> DataFrame:
        for step in self._steps:
            df = step.transform(df, config)
        return df
