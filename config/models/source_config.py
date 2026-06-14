from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, computed_field, model_validator


class StreamingConfig(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    trigger: Literal["availableNow", "processingTime"]
    checkpoint_location: str = Field(alias="checkpointLocation")
    processing_time: str | None = Field(default=None, alias="processingTime")

    @model_validator(mode="after")
    def _require_interval(self) -> StreamingConfig:
        if self.trigger == "processingTime" and not self.processing_time:
            raise ValueError(
                "processingTime trigger requires 'processingTime' field (e.g. '5 seconds')"
            )
        return self


class SparkFieldConfig(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    name: str
    type: str
    nullable: bool = True


class SparkSchemaConfig(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    type: Literal["struct"] = "struct"
    fields: list[SparkFieldConfig]


class SecretRef(BaseModel):
    """Reference to a Databricks secret (resolved at runtime via dbutils.secrets.get)."""

    model_config = ConfigDict(populate_by_name=True)

    scope: str
    key: str


class ServicePrincipalRef(BaseModel):
    """References to the three Databricks secrets that compose an AAD Service
    Principal credential. Used by the Schema Registry client when running on
    serverless compute (where IMDS / Managed Identity is not reachable)."""

    model_config = ConfigDict(populate_by_name=True)

    tenant_id_secret: SecretRef = Field(alias="tenantIdSecret")
    client_id_secret: SecretRef = Field(alias="clientIdSecret")
    client_secret_secret: SecretRef = Field(alias="clientSecretSecret")


class SchemaRegistryRef(BaseModel):
    """Reference to an AVRO schema in Azure Schema Registry.

    The schema is resolved once at job startup and cached as a JSON string for the
    lifetime of the streaming query. To pick up a new schema version the job must
    be restarted with a bumped `version` — appropriate when schemas are stable and
    versioning is performed deliberately by the producer team.

    The Schema Registry endpoint is colocated with the Event Hubs namespace at
    `<namespace>.servicebus.windows.net` and is **not** declared here; the reader
    derives it from `EventHubsSourceConfig.namespace`.

    Auth: if `credential` is provided, the reader uses ClientSecretCredential
    built from the three referenced secrets. Otherwise it falls back to
    DefaultAzureCredential (only works on compute that exposes IMDS, e.g.
    classic clusters with Managed Identity; will fail on serverless).
    """

    model_config = ConfigDict(populate_by_name=True)

    group: str
    name: str
    version: int = Field(ge=1)
    credential: ServicePrincipalRef | None = None


class AutoloaderSourceConfig(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    type: Literal["autoloader"]
    format: Literal["cloudFiles"] = "cloudFiles"
    path: str
    options: dict[str, str] = Field(default_factory=dict)
    # alias to "schema" to avoid shadowing Pydantic internals in Python
    spark_schema: SparkSchemaConfig | None = Field(default=None, alias="schema")
    streaming: StreamingConfig


class EventHubsSourceConfig(BaseModel):
    """Azure Event Hubs source consumed via its Kafka-compatible endpoint.

    Auth model:
      - **Kafka data plane**: SASL_SSL/PLAIN with a namespace SAS connection
        string (Listen permission) stored in Databricks Secrets.
      - **AVRO deserialization**: two mutually-exclusive paths, picked by which
        field is present in config:
          1. `avroSchema` (inline) — used as-is. No AAD call. Recommended on
             serverless compute or when you don't have a Service Principal.
          2. `schemaRegistry` (resolved from Azure Schema Registry) — needs an
             AAD-authenticated SDK call. Works only on compute that exposes
             IMDS (classic clusters with Managed Identity) or when a
             `credential` block with a Service Principal is provided.

    When both are declared, `avroSchema` wins and `schemaRegistry` is treated as
    documentation/traceability metadata only — the runtime never calls AAD.

    Producers MUST emit pure AVRO binary (no Confluent magic byte, no Azure
    Schema Registry headers — those are ignored by this reader).
    """

    model_config = ConfigDict(populate_by_name=True)

    type: Literal["eventhubs"]
    namespace: str
    event_hub: str = Field(alias="eventHub")
    consumer_group: str = Field(default="$Default", alias="consumerGroup")
    starting_offsets: str = Field(default="latest", alias="startingOffsets")
    connection_string_secret: SecretRef = Field(alias="connectionStringSecret")
    schema_registry: SchemaRegistryRef | None = Field(default=None, alias="schemaRegistry")
    avro_schema: dict[str, Any] | None = Field(default=None, alias="avroSchema")
    options: dict[str, str] = Field(default_factory=dict)
    streaming: StreamingConfig

    @model_validator(mode="after")
    def _require_schema_source(self) -> EventHubsSourceConfig:
        if self.avro_schema is None and self.schema_registry is None:
            raise ValueError(
                "Event Hubs source requires either 'avroSchema' (inline) or "
                "'schemaRegistry' (resolved via AAD) — neither was provided."
            )
        return self

    @computed_field
    @property
    def bootstrap_servers(self) -> str:
        return f"{self.namespace}.servicebus.windows.net:9093"

    @computed_field
    @property
    def schema_registry_fqdn(self) -> str:
        return f"{self.namespace}.servicebus.windows.net"


# Discriminated union — Pydantic resolves concrete type via the "type" field
SourceConfig = Annotated[
    AutoloaderSourceConfig | EventHubsSourceConfig,
    Field(discriminator="type"),
]
