from __future__ import annotations

from pyspark.sql import SparkSession


class SparkSessionBuilder:
    """SparkSession factory.

    In Databricks Jobs use get_active() — the session is pre-initialized by the runtime.
    Use get_or_create() only for local development and unit tests.
    """

    @staticmethod
    def get_active() -> SparkSession:
        session = SparkSession.getActiveSession()
        if session is None:
            raise RuntimeError(
                "No active SparkSession. "
                "Run inside a Databricks cluster or call get_or_create() for local dev."
            )
        return session

    @staticmethod
    def get_or_create(
        app_name: str = "ingestion_engine",
        extra_config: dict[str, str] | None = None,
    ) -> SparkSession:
        builder = SparkSession.builder.appName(app_name)
        for key, value in (extra_config or {}).items():
            builder = builder.config(key, value)
        return builder.getOrCreate()
