from __future__ import annotations

import json
import logging
import sys
from typing import Any

from domain.interfaces.logger import PipelineLogger
from domain.models.pipeline_result import PipelineResult


class StdoutLogger(PipelineLogger):
    """Structured logger that writes to stdout via Python logging.

    Visible in Databricks cluster logs and Job run output.
    persist_result() emits a JSON line — Phase 5 replaces it with DeltaLogWriter.
    """

    def __init__(self, pipeline_id: str, level: str = "INFO") -> None:
        self._pipeline_id = pipeline_id
        self._log = logging.getLogger(f"ingestion_engine.{pipeline_id}")
        self._log.setLevel(getattr(logging, level.upper(), logging.INFO))

        if not self._log.handlers:
            handler = logging.StreamHandler(sys.stdout)
            handler.setFormatter(
                logging.Formatter("%(asctime)s %(levelname)-8s %(name)s | %(message)s")
            )
            self._log.addHandler(handler)

    # ------------------------------------------------------------------
    # PipelineLogger contract
    # ------------------------------------------------------------------

    def info(self, message: str, **context: Any) -> None:
        self._log.info(self._fmt(message, **context))

    def warning(self, message: str, **context: Any) -> None:
        self._log.warning(self._fmt(message, **context))

    def error(
        self, message: str, error: Exception | None = None, **context: Any
    ) -> None:
        if error is not None:
            context["error"] = f"{type(error).__name__}({error})"
        self._log.error(self._fmt(message, **context))

    def persist_result(self, result: PipelineResult) -> None:
        self._log.info("PIPELINE_RESULT %s", json.dumps(result.to_log_dict()))

    # ------------------------------------------------------------------
    # internals
    # ------------------------------------------------------------------

    @staticmethod
    def _fmt(message: str, **context: Any) -> str:
        if not context:
            return message
        pairs = " ".join(
            f"{k}={type(v).__name__}({v})" if isinstance(v, Exception) else f"{k}={v}"
            for k, v in context.items()
        )
        return f"{message} | {pairs}"
