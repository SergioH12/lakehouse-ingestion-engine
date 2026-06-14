from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, computed_field


class MergeConfig(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    enabled: bool = False
    keys: list[str] = Field(default_factory=list)


class SinkConfig(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    catalog: str
    # alias to "schema" to match JSON contract while avoiding name collision in Python
    db_schema: str = Field(alias="schema")
    table: str
    format: Literal["delta"] = "delta"
    mode: Literal["append", "merge"]
    path: str | None = None
    partition_by: list[str] = Field(default_factory=list, alias="partitionBy")
    merge: MergeConfig = Field(default_factory=MergeConfig)

    @computed_field
    @property
    def full_table_name(self) -> str:
        return f"{self.catalog}.{self.db_schema}.{self.table}"
