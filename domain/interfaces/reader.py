from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

from pyspark.sql import DataFrame, SparkSession

if TYPE_CHECKING:
    from config.models.pipeline_config import PipelineConfig


class Reader(ABC):
    """Source reader contract. Always returns a streaming DataFrame."""

    @abstractmethod
    def read(self, spark: SparkSession, config: PipelineConfig) -> DataFrame: ...
