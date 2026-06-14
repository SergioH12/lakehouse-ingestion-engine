from __future__ import annotations

import json
from typing import cast

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.avro.functions import from_avro

from config.models.pipeline_config import PipelineConfig
from config.models.source_config import EventHubsSourceConfig, SchemaRegistryRef
from domain.interfaces.reader import Reader


class EventHubsReader(Reader):
    """Reads from Azure Event Hubs via its Kafka-compatible endpoint and
    deserializes AVRO payloads.

    Schema resolution priority:
      1. `source.avro_schema` (inline JSON) — used as-is. Zero AAD calls.
         This is the only path that works on serverless compute today (no
         IMDS, no Service Principal access).
      2. `source.schema_registry` — fetched once at startup from Azure Schema
         Registry via AAD. Requires DefaultAzureCredential to resolve (IMDS
         on classic clusters, or an explicit Service Principal credential).

    Kafka data-plane auth is SASL_SSL/PLAIN with the namespace SAS connection
    string from Databricks Secrets (Listen permission).
    """

    def read(self, spark: SparkSession, config: PipelineConfig) -> DataFrame:
        source = cast(EventHubsSourceConfig, config.source)

        connection_string = self._resolve_secret(spark, source)
        schema_json = self._resolve_schema(source)

        jaas_config = (
            "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
            f'username="$ConnectionString" password="{connection_string}";'
        )

        raw_df = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", source.bootstrap_servers)
            .option("subscribe", source.event_hub)
            .option("startingOffsets", source.starting_offsets)
            .option("kafka.security.protocol", "SASL_SSL")
            .option("kafka.sasl.mechanism", "PLAIN")
            .option("kafka.sasl.jaas.config", jaas_config)
            .option("kafka.group.id", source.consumer_group)
            .option("kafka.request.timeout.ms", "60000")
            .option("kafka.session.timeout.ms", "30000")
            .options(**source.options)
            .load()
        )

        return self._decode_avro(raw_df, schema_json)

    @staticmethod
    def _resolve_secret(spark: SparkSession, source: EventHubsSourceConfig) -> str:
        try:
            from pyspark.dbutils import DBUtils  # type: ignore[import]
        except ImportError as exc:
            raise RuntimeError(
                "Event Hubs reader requires Databricks runtime (dbutils) to resolve secrets."
            ) from exc
        return DBUtils(spark).secrets.get(
            scope=source.connection_string_secret.scope,
            key=source.connection_string_secret.key,
        )

    @staticmethod
    def _resolve_schema(source: EventHubsSourceConfig) -> str:
        if source.avro_schema is not None:
            return json.dumps(source.avro_schema)
        if source.schema_registry is None:
            raise ValueError(
                "Event Hubs source has neither 'avroSchema' nor 'schemaRegistry'."
            )
        return EventHubsReader._fetch_schema_from_registry(
            source.schema_registry_fqdn, source.schema_registry
        )

    @staticmethod
    def _fetch_schema_from_registry(fqdn: str, ref: SchemaRegistryRef) -> str:
        try:
            from azure.identity import DefaultAzureCredential  # type: ignore[import]
            from azure.schemaregistry import SchemaRegistryClient  # type: ignore[import]
        except ImportError as exc:
            raise RuntimeError(
                "Event Hubs reader requires 'azure-schemaregistry' and 'azure-identity' "
                "to resolve AVRO schemas from Schema Registry. Install them on the "
                "cluster, or declare 'avroSchema' inline in the source config."
            ) from exc

        client = SchemaRegistryClient(
            fully_qualified_namespace=fqdn,
            credential=DefaultAzureCredential(),
        )
        schema = client.get_schema(
            group_name=ref.group,
            name=ref.name,
            version=ref.version,
        )
        return schema.definition

    @staticmethod
    def _decode_avro(raw_df: DataFrame, schema_json: str) -> DataFrame:
        return (
            raw_df.select(
                from_avro(F.col("value"), schema_json).alias("_payload"),
                F.col("key").cast("string").alias("_eh_key"),
                F.col("topic").alias("_eh_event_hub"),
                F.col("partition").alias("_eh_partition"),
                F.col("offset").alias("_eh_offset"),
                F.col("timestamp").alias("_eh_timestamp"),
            )
            .select(
                "_payload.*",
                "_eh_key",
                "_eh_event_hub",
                "_eh_partition",
                "_eh_offset",
                "_eh_timestamp",
            )
        )
