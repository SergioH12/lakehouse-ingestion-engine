from __future__ import annotations

from typing import Callable

from pyspark.sql.streaming import StreamingQuery

from config.models.pipeline_config import PipelineConfig
from config.models.source_config import AutoloaderSourceConfig, EventHubsSourceConfig
from domain.interfaces.logger import PipelineLogger
from domain.interfaces.reader import Reader
from domain.interfaces.transformer import Transformer
from domain.interfaces.writer import Writer
from infrastructure.readers.autoloader_reader import AutoloaderReader
from infrastructure.readers.eventhubs_reader import EventHubsReader
from infrastructure.transformers.column_transformer import ColumnTransformer
from infrastructure.transformers.composite_transformer import CompositeTransformer
from infrastructure.transformers.dq_transformer import DQTransformer
from infrastructure.transformers.filter_transformer import FilterTransformer
from infrastructure.transformers.schema_transformer import SchemaTransformer
from infrastructure.writers.delta_append_writer import DeltaAppendWriter
from infrastructure.writers.delta_merge_writer import DeltaMergeWriter
from application.pipeline import Pipeline


class PipelineFactory:
    """Wires config → concrete components → Pipeline.

    Reader      : AutoloaderReader | EventHubsReader
    Transformer : CompositeTransformer [Schema → Column → Filter → DQ]
    Writer      : DeltaAppendWriter | DeltaMergeWriter
    record_counter (optional): injected by main.py when MetricsCollector is active
    """

    @staticmethod
    def build(
        config: PipelineConfig,
        logger: PipelineLogger,
        record_counter: Callable[[StreamingQuery], int] | None = None,
    ) -> Pipeline:
        return Pipeline(
            config=config,
            reader=PipelineFactory._reader(config),
            transformer=PipelineFactory._transformer(),
            writer=PipelineFactory._writer(config, logger),
            logger=logger,
            record_counter=record_counter,
        )

    # ------------------------------------------------------------------
    # component builders
    # ------------------------------------------------------------------

    @staticmethod
    def _reader(config: PipelineConfig) -> Reader:
        if isinstance(config.source, AutoloaderSourceConfig):
            return AutoloaderReader()
        if isinstance(config.source, EventHubsSourceConfig):
            return EventHubsReader()
        raise ValueError(f"Unsupported source type: '{config.source.type}'")

    @staticmethod
    def _transformer() -> Transformer:
        return CompositeTransformer(
            steps=[
                SchemaTransformer(),
                ColumnTransformer(),
                FilterTransformer(),
                DQTransformer(),
            ]
        )

    @staticmethod
    def _writer(config: PipelineConfig, logger: PipelineLogger) -> Writer:
        if config.sink.mode == "merge" and config.sink.merge.enabled:
            return DeltaMergeWriter(logger=logger)
        return DeltaAppendWriter(logger=logger)
