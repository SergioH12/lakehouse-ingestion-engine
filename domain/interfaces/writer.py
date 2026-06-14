from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery

if TYPE_CHECKING:
    from config.models.pipeline_config import PipelineConfig


class Writer(ABC):
    """Delta Lake writer contract.

    Returns StreamingQuery (not None) so Pipeline can call awaitTermination()
    and inspect progress — applies to both availableNow and processingTime triggers.
    """

    @abstractmethod
    def write(self, df: DataFrame, config: PipelineConfig) -> StreamingQuery: ...
