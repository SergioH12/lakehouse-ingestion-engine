from __future__ import annotations

from enum import Enum

from pydantic import BaseModel, ConfigDict, Field, model_validator

from config.models.dq_config import DataQualityConfig
from config.models.logging_config import LoggingConfig, RetryPolicyConfig
from config.models.sink_config import SinkConfig
from config.models.source_config import SourceConfig
from config.models.transformation_config import TransformationConfig


class IncrementalStrategy(str, Enum):
    AUTOLOADER = "autoloader"
    EVENTHUBS = "eventhubs"


class IncrementalConfig(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    enabled: bool = True
    strategy: IncrementalStrategy = IncrementalStrategy.AUTOLOADER


class PipelineConfig(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    pipeline_id: str
    datasource: str
    dataset: str
    source: SourceConfig
    transformations: TransformationConfig = Field(default_factory=TransformationConfig)
    incremental: IncrementalConfig = Field(default_factory=IncrementalConfig)
    sink: SinkConfig
    data_quality: DataQualityConfig = Field(default_factory=DataQualityConfig)
    logging: LoggingConfig = Field(default_factory=LoggingConfig)
    retry_policy: RetryPolicyConfig = Field(default_factory=RetryPolicyConfig)

    @model_validator(mode="after")
    def _validate_merge_keys(self) -> PipelineConfig:
        if self.sink.mode == "merge" and self.sink.merge.enabled and not self.sink.merge.keys:
            raise ValueError(
                "sink.merge.keys must be non-empty when mode='merge' and merge.enabled=true"
            )
        return self

