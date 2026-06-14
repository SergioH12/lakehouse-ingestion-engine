from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

from pyspark.sql import DataFrame

if TYPE_CHECKING:
    from config.models.pipeline_config import PipelineConfig


class Transformer(ABC):
    """Stateless transformation step contract."""

    @abstractmethod
    def transform(self, df: DataFrame, config: PipelineConfig) -> DataFrame: ...
