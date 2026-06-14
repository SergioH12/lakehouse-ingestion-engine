from __future__ import annotations

import time
from typing import Callable, TypeVar

from config.models.logging_config import RetryPolicyConfig
from domain.interfaces.logger import PipelineLogger

T = TypeVar("T")


class RetryHandler:
    """Wraps a callable with linear-backoff retry logic.

    max_retries=0 means one attempt with no retries.
    Retries target transient failures (network, metastore timeouts, etc.).
    For continuous processingTime pipelines, retries cover startup failures only.
    """

    def __init__(self, config: RetryPolicyConfig) -> None:
        self._config = config

    def execute(
        self,
        fn: Callable[[], T],
        logger: PipelineLogger | None = None,
    ) -> T:
        last_exc: Exception | None = None

        for attempt in range(self._config.max_retries + 1):
            try:
                return fn()
            except Exception as exc:
                last_exc = exc
                remaining = self._config.max_retries - attempt

                if remaining > 0:
                    if logger is not None:
                        logger.warning(
                            f"Attempt {attempt + 1} failed — retrying in "
                            f"{self._config.backoff_seconds}s "
                            f"({remaining} attempt(s) remaining)",
                            error=exc,
                        )
                    time.sleep(self._config.backoff_seconds)
                else:
                    if logger is not None:
                        logger.error(
                            f"All {self._config.max_retries + 1} attempt(s) exhausted",
                            error=exc,
                        )

        raise last_exc  # type: ignore[misc]
