from __future__ import annotations

import threading
from copy import copy
from dataclasses import dataclass, field
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener


@dataclass
class QueryMetrics:
    total_input_rows: int = 0
    total_batches: int = 0
    batch_durations_ms: list[int] = field(default_factory=list)

    @property
    def avg_batch_duration_ms(self) -> float:
        if not self.batch_durations_ms:
            return 0.0
        return sum(self.batch_durations_ms) / len(self.batch_durations_ms)

    @property
    def total_duration_ms(self) -> int:
        return sum(self.batch_durations_ms)


class MetricsCollector(StreamingQueryListener):
    """Accumulates per-query metrics across all micro-batches.

    Replaces Pipeline._count_processed fallback (recentProgress ≤ 100 batches)
    with an exact cumulative total via the Spark StreamingQueryListener API.

    Usage:
        collector = MetricsCollector().register(spark)
        try:
            pipeline = PipelineFactory.build(
                config, logger,
                record_counter=lambda q: collector.get_metrics(str(q.id)).total_input_rows,
            )
            retry.execute(lambda: pipeline.run(spark), logger=logger)
        finally:
            collector.deregister()
    """

    def __init__(self) -> None:
        self._metrics: dict[str, QueryMetrics] = {}
        self._lock = threading.Lock()
        self._spark: SparkSession | None = None

    # ------------------------------------------------------------------
    # StreamingQueryListener callbacks (called from Spark executor threads)
    # ------------------------------------------------------------------

    def onQueryStarted(self, event: Any) -> None:
        with self._lock:
            self._metrics[str(event.id)] = QueryMetrics()

    def onQueryProgress(self, event: Any) -> None:
        qid = str(event.progress.id)
        with self._lock:
            if qid not in self._metrics:
                self._metrics[qid] = QueryMetrics()
            m = self._metrics[qid]
            m.total_input_rows += int(event.progress.numInputRows)
            m.total_batches += 1
            m.batch_durations_ms.append(int(event.progress.batchDuration))

    def onQueryTerminated(self, event: Any) -> None:
        pass  # metrics remain accessible after termination for post-run reads

    # ------------------------------------------------------------------
    # public API
    # ------------------------------------------------------------------

    def get_metrics(self, query_id: str) -> QueryMetrics:
        with self._lock:
            return copy(self._metrics.get(query_id, QueryMetrics()))

    def register(self, spark: SparkSession) -> MetricsCollector:
        self._spark = spark
        spark.streams.addListener(self)
        return self

    def deregister(self) -> None:
        if self._spark is not None:
            self._spark.streams.removeListener(self)
            self._spark = None
