from __future__ import annotations

import json
from typing import Any, TYPE_CHECKING

from pydantic import ValidationError

from config.models.pipeline_config import PipelineConfig

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class ConfigLoader:
    """Loads and validates PipelineConfig from JSON (local, DBFS, or ADLS)."""

    @staticmethod
    def load(path: str, spark: SparkSession | None = None) -> PipelineConfig:
        raw = ConfigLoader._read_json(path, spark)
        return ConfigLoader._parse(raw, source=path)

    @staticmethod
    def load_multi(path: str, spark: SparkSession | None = None) -> list[PipelineConfig]:
        raw = ConfigLoader._read_json(path, spark)
        items: list[dict[str, Any]] = raw if isinstance(raw, list) else [raw]
        return [ConfigLoader._parse(item, source=path) for item in items]

    @staticmethod
    def load_from_dict(data: dict[str, Any]) -> PipelineConfig:
        return ConfigLoader._parse(data, source="<dict>")

    @staticmethod
    def load_from_string(json_string: str) -> PipelineConfig:
        try:
            return PipelineConfig.model_validate_json(json_string)
        except ValidationError as exc:
            raise ValueError(f"Invalid pipeline config JSON:\n{exc}") from exc

    # ------------------------------------------------------------------
    # internals
    # ------------------------------------------------------------------

    @staticmethod
    def _parse(raw: dict[str, Any], source: str) -> PipelineConfig:
        try:
            return PipelineConfig.model_validate(raw)
        except ValidationError as exc:
            raise ValueError(f"Invalid pipeline config from '{source}':\n{exc}") from exc

    @staticmethod
    def _read_json(
        path: str, spark: SparkSession | None
    ) -> dict[str, Any] | list[dict[str, Any]]:
        if path.startswith(("abfss://", "wasbs://", "gs://")):
            return ConfigLoader._read_cloud(path, spark)
        local = path.replace("dbfs:/", "/dbfs/")
        with open(local, "r", encoding="utf-8") as fh:
            return json.load(fh)

    @staticmethod
    def _read_cloud(
        path: str, spark: SparkSession | None
    ) -> dict[str, Any] | list[dict[str, Any]]:
        if spark is None:
            raise ValueError(
                f"SparkSession is required to read from cloud storage: '{path}'"
            )
        rows = spark.read.option("wholetext", "true").text(path).collect()
        if not rows:
            raise FileNotFoundError(f"Config file not found or empty: '{path}'")
        raw = "\n".join(r["value"] for r in rows).lstrip("﻿￾").lstrip()
        return json.loads(raw)
