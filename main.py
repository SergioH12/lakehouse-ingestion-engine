from __future__ import annotations

from application.pipeline_factory import PipelineFactory
from application.retry_handler import RetryHandler
from config.loader import ConfigLoader
from config.models.pipeline_config import PipelineConfig
from observability.metrics_collector import MetricsCollector
from observability.structured_logger import StructuredLogger
from utils.spark_session import SparkSessionBuilder


CONFIG_PATH = (
    "abfss://configs@mastersahs002sta.dfs.core.windows.net/ingest_config/config.json"
)


def main() -> None:
    spark = SparkSessionBuilder.get_active()
    configs = ConfigLoader.load_multi(CONFIG_PATH, spark)

    collector = MetricsCollector().register(spark)
    failures: list[str] = []
    try:
        for config in configs:
            try:
                _run_pipeline(config, spark, collector)
            except Exception as exc:  # noqa: BLE001
                failures.append(f"{config.pipeline_id}: {exc}")
    finally:
        collector.deregister()

    if failures:
        raise SystemExit(
            "One or more pipelines failed:\n  - " + "\n  - ".join(failures)
        )


def _run_pipeline(
    config: PipelineConfig,
    spark,
    collector: MetricsCollector,
) -> None:
    logger = StructuredLogger(
        pipeline_id=config.pipeline_id,
        level=config.logging.level.value,
        spark=spark,
        log_table=config.logging.table,
    )
    pipeline = PipelineFactory.build(
        config,
        logger,
        record_counter=lambda q: collector.get_metrics(str(q.id)).total_input_rows,
    )
    RetryHandler(config.retry_policy).execute(
        lambda: pipeline.run(spark),
        logger=logger,
    )


if __name__ == "__main__":
    main()
