from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class TransformationConfig(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    select: list[str] = Field(default_factory=list)
    rename: dict[str, str] = Field(default_factory=dict)
    casts: dict[str, str] = Field(default_factory=dict)
    filters: list[str] = Field(default_factory=list)
