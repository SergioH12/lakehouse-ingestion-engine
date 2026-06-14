from __future__ import annotations

import re

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from config.models.dq_config import DQAction
from config.models.pipeline_config import PipelineConfig
from domain.interfaces.transformer import Transformer

_SAFE_NAME_RE = re.compile(r"[^a-zA-Z0-9_]")


def _safe_col_name(name: str) -> str:
    return _SAFE_NAME_RE.sub("_", name)


class DQTransformer(Transformer):
    """Applies data quality expectations inline.

    DROP  — invalid rows filtered out immediately; no metadata column added.
    WARN  — tags rows with _dq_warn_<name> (bool); writer logs count, keeps rows.
    FAIL  — tags rows with _dq_fail_<name> (bool); writer raises if count > 0.

    Both WARN and FAIL marker columns are stripped by BaseDeltaWriter before
    the batch is committed to Delta.
    """

    def transform(self, df: DataFrame, config: PipelineConfig) -> DataFrame:
        if not config.data_quality.enabled:
            return df

        for exp in config.data_quality.expectations:
            rule = F.expr(exp.rule)
            safe = _safe_col_name(exp.name)

            if exp.action == DQAction.DROP:
                df = df.filter(rule)

            elif exp.action == DQAction.WARN:
                df = df.withColumn(
                    f"_dq_warn_{safe}",
                    F.when(~rule, F.lit(True)).otherwise(F.lit(None).cast("boolean")),
                )

            elif exp.action == DQAction.FAIL:
                df = df.withColumn(
                    f"_dq_fail_{safe}",
                    F.when(~rule, F.lit(True)).otherwise(F.lit(None).cast("boolean")),
                )

        return df
