from __future__ import annotations

from enum import Enum

from pydantic import BaseModel, ConfigDict, Field


class DQAction(str, Enum):
    DROP = "drop"
    FAIL = "fail"
    WARN = "warn"


class DQExpectation(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    name: str
    rule: str  # SQL expression evaluated as df.filter(~F.expr(rule))
    action: DQAction


class DataQualityConfig(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    enabled: bool = True
    expectations: list[DQExpectation] = Field(default_factory=list)
