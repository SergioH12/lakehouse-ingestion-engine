# Ingestion Engine — Lakehouse NTIC

---

## Índice

1. [Visión general](#visión-general)
2. [Arquitectura](#arquitectura)
3. [Estructura del proyecto](#estructura-del-proyecto)
4. [Diseño del lago de datos](#diseño-del-lago-de-datos)
5. [Configuración](#configuración)
6. [Orígenes soportados](#orígenes-soportados)
7. [Transformaciones](#transformaciones)
8. [Calidad de datos (DQ)](#calidad-de-datos-dq)
9. [Escritura Delta](#escritura-delta)
10. [Observabilidad](#observabilidad)
11. [Prerrequisitos de infraestructura](#prerrequisitos-de-infraestructura)
12. [Despliegue end-to-end](#despliegue-end-to-end)
13. [Operaciones comunes](#operaciones-comunes)
14. [Decisiones arquitectónicas](#decisiones-arquitectónicas)
15. [Migraciones pendientes](#migraciones-pendientes)
16. [Desarrollo local y tests](#desarrollo-local-y-tests)
17. [Estado final de tablas tras ejecucion del Job](#Estado-final-de-tablas-tras-ejecucion-del-Job)

---

## Visión general


Este proyecto implementa un motor de ingesta genérico y declarativo que carga datos a **Delta Lake (Unity Catalog)** desde **ADLS Gen2** y **Azure Event Hubs**, usando **Spark Structured Streaming**. Su propósito es estandarizar la ingesta de datos hacia la capa Bronze de una arquitectura Lakehouse, proporcionando una forma consistente de leer, transformar y persistir información desde distintas fuentes Azure hacia tablas Delta gobernadas por Unity Catalog.

Cada pipeline define explícitamente su origen, las transformaciones a aplicar y el destino final de los datos. El motor soporta ingestión tanto batch como streaming mediante Auto Loader sobre ADLS y Event Hubs vía interfaz Kafka, aplicando un flujo de transformaciones antes de escribir en Delta Lake en modo `append` o `merge`. Además, todas las ejecuciones quedan registradas junto con métricas operativas para facilitar la trazabilidad y observabilidad de la plataforma.

### Estado actual del despliegue

- Cinco pipelines productivos:
  - `erp_inventario_bronze` — Parquet → Delta MERGE (claves `product_id` + `warehouse_id`)
  - `meteorologia_satelite_bronze` — Imágenes JPG (`binaryFile`) → Delta append
  - `ventas_online_api_bronze` — JSON → Delta MERGE (clave `order_id`)
  - `sensores_iot_bronze` — Event Hubs `sensores` (AVRO) → Delta append
  - `eventos_web_rt_bronze` — Event Hubs `eventos` (AVRO) → Delta append
- Compute: **Databricks serverless** (sin cluster clásico, sin Job Cluster por restricciones de suscripción).
- Auth a Schema Registry: **deshabilitado por restricción organizativa** (sin acceso a Entra ID para crear SP). El AVRO va inline en el config — ver [Decisiones arquitectónicas](#decisiones-arquitectónicas-y-gotchas) §3.

---

## Arquitectura

### Clean Architecture en cuatro capas

```
┌──────────────────────────────────────────────────────────────┐
│  main.py  —  entry point del Databricks Job                  │
└──────────────────────────┬───────────────────────────────────┘
                           │
          ┌────────────────▼────────────────┐
          │       APPLICATION LAYER         │
          │  Pipeline · PipelineFactory     │
          │  RetryHandler                   │
          └────────┬──────────────┬─────────┘
                   │              │
     ┌─────────────▼───┐   ┌──────▼──────────────┐
     │   DOMAIN LAYER  │   │   CONFIG LAYER       │
     │  Reader (ABC)   │   │  PipelineConfig      │
     │  Transformer    │   │  SourceConfig        │
     │  Writer (ABC)   │   │  SinkConfig          │
     │  PipelineLogger │   │  (Pydantic v2)       │
     └─────────────────┘   └──────────────────────┘
                   │
    ┌──────────────▼─────────────────────────────────────┐
    │            INFRASTRUCTURE LAYER                    │
    │  readers/          transformers/      writers/     │
    │  AutoloaderReader  CompositeTransf.   DeltaAppend  │
    │  EventHubsReader   SchemaTransf.      DeltaMerge   │
    │                    ColumnTransf.                   │
    │                    FilterTransf.                   │
    │                    DQTransformer                   │
    └────────────────────────────────────────────────────┘
                   │  cross-cutting
    ┌──────────────▼─────────────────────────────────────┐
    │            OBSERVABILITY                           │
    │  StructuredLogger → StdoutLogger                   │
    │                   → DeltaLogWriter (ingestion_logs)│
    │  MetricsCollector (StreamingQueryListener)         │
    └────────────────────────────────────────────────────┘
```


### Flujo de datos por ejecución

```
config.json (lista de pipelines en ADLS)
    │ ConfigLoader.load_multi(CONFIG_PATH, spark)
    ▼
list[PipelineConfig] (Pydantic validado, BOM-tolerant)
    │ for each → PipelineFactory.build()
    ▼
Pipeline.run(spark)
    │
    ├─► reader.read()          → Streaming DataFrame (raw)
    ├─► transformer.transform()
    │       SchemaTransformer  → enforce tipos del schema declarado
    │       ColumnTransformer  → select → rename → cast
    │       FilterTransformer  → SQL WHERE clauses
    │       DQTransformer      → DROP / WARN / FAIL expectations
    │                          → Streaming DataFrame (limpio)
    ├─► writer.write()
    │       foreachBatch:
    │         _enforce_dq()    → cuenta _dq_fail_* / loguea _dq_warn_*
    │         DeltaAppend      → saveAsTable (append)
    │         DeltaMerge       → MERGE INTO (upsert)
    │       trigger:
    │         availableNow     → único soportado en serverless
    │         processingTime   → requiere Job Cluster clásico
    ├─► query.awaitTermination()
    └─► logger.persist_result()
              StdoutLogger     → Python logging → driver stdout
              DeltaLogWriter   → main.monitoring.ingestion_logs
```

### Principios de diseño

1. **Una fuente de verdad para la configuración**. `config.json` está diseñado de tal manera que sea la unica pieza que cambie en producción.
2. **Validación al borde**. El JSON pasa por Pydantic v2 ([`config/models/`](config/models/)) antes de tocar Spark. Si está malformado o le faltan campos, el job revienta con mensaje claro en segundos, no a mitad del primer micro-batch.
3. **Fallos aislados entre pipelines**. Si `sensores_iot_bronze` falla tras agotar reintentos, `eventos_web_rt_bronze` sigue ejecutándose. `main()` colecciona los fallos y termina con `SystemExit` listándolos — ver [`main.py:24-37`](main.py#L24-L37).
4. **Resiliencia tipada**. `RetryHandler` ([`application/retry_handler.py`](application/retry_handler.py)) hace backoff lineal configurable por pipeline. Las excepciones de Spark/Delta no rompen el job entero — se reportan con contexto.
5. **Observabilidad-as-data**. Cada run escribe una fila a `main.monitoring.ingestion_logs` (success/fail, records procesados, ms de ejecución). Consultable con SQL como cualquier otra tabla Delta — no hay "logs locked away in cluster files".

---

## Estructura del proyecto

```
ingestion_engine/
│
├── main.py                          # Entry point — Databricks Job
│
├── domain/                          # Contratos puros (ABCs), sin Spark imports directos
│   ├── interfaces/
│   │   ├── reader.py                # Reader ABC
│   │   ├── transformer.py           # Transformer ABC
│   │   ├── writer.py                # Writer ABC → StreamingQuery
│   │   └── logger.py                # PipelineLogger ABC
│   └── models/
│       └── pipeline_result.py       # PipelineResult + PipelineStatus
│
├── config/                          # Carga y validación de configuración
│   ├── loader.py                    # ConfigLoader (ADLS)
│   └── models/
│       ├── pipeline_config.py       # PipelineConfig — modelo raíz
│       ├── source_config.py         # AutoloaderSourceConfig | EventHubsSourceConfig
│       ├── sink_config.py           # SinkConfig + MergeConfig
│       ├── transformation_config.py # TransformationConfig
│       ├── dq_config.py             # DataQualityConfig + DQExpectation
│       └── logging_config.py        # LoggingConfig + RetryPolicyConfig
│
├── application/                     # Orquestación — sin lógica de negocio
│   ├── pipeline.py                  # Pipeline — read → transform → write → await
│   ├── pipeline_factory.py          # PipelineFactory — wiring config → componentes
│   └── retry_handler.py             # RetryHandler — backoff lineal configurable
│
├── infrastructure/                  # Implementaciones concretas
│   ├── readers/
│   │   ├── autoloader_reader.py     # ADLS via CloudFiles (JSON / PARQUET / binaryFile)
│   │   └── eventhubs_reader.py      # Event Hubs (Kafka surface) + AVRO inline schema
│   ├── transformers/
│   │   ├── composite_transformer.py # Cadena de transformers
│   │   ├── schema_transformer.py    # Enforce tipos post-read
│   │   ├── column_transformer.py    # select → rename → cast
│   │   ├── filter_transformer.py    # SQL WHERE clauses
│   │   └── dq_transformer.py        # Expectations con DROP / WARN / FAIL
│   └── writers/
│       ├── base_delta_writer.py     # DQ enforcement + trigger helpers
│       ├── delta_append_writer.py   # Append via foreachBatch
│       └── delta_merge_writer.py    # Upsert MERGE INTO via foreachBatch
│
├── observability/
│   ├── stdout_logger.py             # Logger a stdout (Python logging)
│   ├── structured_logger.py         # StdoutLogger + DeltaLogWriter
│   ├── delta_log_writer.py          # Escribe PipelineResult → ingestion_logs
│   └── metrics_collector.py         # StreamingQueryListener — conteo exacto
│
├── utils/
│   ├── spark_session.py             # SparkSessionBuilder
│   └── schema_utils.py              # string_to_spark_type, schema_config_to_spark_schema
│
└── tests/
    └── unit/                        # 12 tests, Spark mockeado
        ├── test_config.py
        └── test_pipeline.py
```

### Mapa de archivos clave

| Pregunta | Archivo |
|---|---|
| ¿Dónde está el entry point del job? | [main.py](main.py) |
| ¿Dónde está la ruta del config.json? | [main.py:12-14](main.py#L12-L14) |
| ¿Cómo se cargan los configs desde ADLS? | [config/loader.py](config/loader.py) — método `_read_cloud` |
| ¿Cuál es el contract de un pipeline? | [config/models/pipeline_config.py](config/models/pipeline_config.py) |
| ¿Cómo se autentica a Event Hubs? | [infrastructure/readers/eventhubs_reader.py](infrastructure/readers/eventhubs_reader.py) — método `_resolve_secret` |
| ¿Cómo se decodifica AVRO? | [infrastructure/readers/eventhubs_reader.py](infrastructure/readers/eventhubs_reader.py) — método `_decode_avro` + `_resolve_schema` |
| ¿Cómo se hace el MERGE INTO? | [infrastructure/writers/delta_merge_writer.py](infrastructure/writers/delta_merge_writer.py) |
| ¿Cómo se cuentan registros? | [observability/metrics_collector.py](observability/metrics_collector.py) |
| ¿Dónde se persisten los logs estructurados? | [observability/delta_log_writer.py](observability/delta_log_writer.py) |

---

## Diseño del lago de datos

![Arquitectura Lakehouse](docs/img/lakehouses.jpg)

### 1. Fuentes de Datos (*Data Sources*)
 
FarmIA integra seis fuentes de datos heterogéneas que alimentan el pipeline:
 
| Fuente | Descripción | Formato de ingesta |
|---|---|---|
| Ventas online | Transacciones del e-commerce | JSON |
| Inventario local | Sistema de gestión de stock | Parquet |
| Proveedores | Datos de envíos y logística | Parquet |
| Clima externo | Información meteorológica para predicción de cosechas | JPEG / archivos |
| App móvil y redes sociales | Eventos de clientes en tiempo real | Apache Kafka (streaming) |
| Sensores IoT | Lecturas de temperatura, humedad y calidad del suelo | Apache Kafka (streaming) |
 
 
---
 
### 2. Landing Zone
 
Zona de aterrizaje temporal donde los datos crudos llegan antes de cualquier transformación. Actúa como buffer de entrada desacoplando las fuentes del procesamiento interno.
 
---
 
### 3. Capa Bronze — *Raw Data*
 
> **Catalog:** `main` | **Layer:** `Bronze`
 
Almacena los datos en formato delta. Cada tabla corresponde directamente a una fuente de datos:
 
| Tabla | Fuente |
|---|---|
| `bronze_comercial.ventas_online` | Ventas del e-commerce |
| `bronze_ops.inventario` | Stock del sistema de gestión local |
| `bronze_ops.proveedores` | Datos de envíos y logística |
| `bronze_ext.clima` | Información meteorológica externa |
| `bronze_comercial.web_app_clients` | Eventos de la app móvil y redes sociales |
| `bronze_iot.sensores` | Lecturas de sensores agrícolas |
 
---
 
## 4. Capa Silver — *Cleaned & Enriched Data*
 
> **Catalog:** `main` | **Layer:** `Silver`
 
Los datos se **limpian, normalizan y enriquecen**. Existe una correspondencia 1:1 con Bronze, garantizando que cada flujo tenga su propio pipeline de calidad antes de ser utilizado en análisis:
 
| Tabla | Origen Bronze |
|---|---|
| `silver_comercial.ventas_online` | `bronze_comercial.ventas_online` |
| `silver_ops.inventario` | `bronze_ops.inventario` |
| `silver_ops.proveedores` | `bronze_ops.proveedores` |
| `silver_ext.clima` | `bronze_ext.clima` |
| `silver_comercial.web_app_clients` | `bronze_comercial.web_app_clients` |
| `silver_iot.sensores` | `bronze_iot.sensores` |
 
---
 
## 5. Capa Gold — *Business-Ready Data*
 
> **Catalog:** `main` | **Layer:** `Gold`
 
Es la capa de **valor de negocio**, donde los datos de múltiples tablas Silver se combinan para generar productos analíticos y de machine learning listos para consumo. Se producen convergencias importantes: varias fuentes Silver alimentan una misma tabla Gold.
 
| Tabla Gold | Fuentes Silver que la alimentan | Propósito |
|---|---|---|
| `gold_ops.optimizacion_inventario` | ventas + inventario | Optimizar niveles de stock |
| `gold_ops.score_proveedores` | inventario + proveedores | Rankear y evaluar proveedores |
| `gold_analytics.demanda_producto` | ventas + inventario + proveedores | Predecir demanda de productos |
| `gold_analytics.recomendacion_cultivo` | **todas las fuentes** | Motor de recomendación agrícola integral |
| `gold_ml.imagenes_satelitales` | clima + IoT | Modelos ML sobre datos de campo |
| `gold_ops.eficiencia_ambiental` | IoT + clima + web_app_clients | Medir y mejorar eficiencia sostenible |
 

> El motor solo cubre hasta la capa *Bronze*
---

### Storage account y contenedores

Un único storage account ADLS Gen2 con **hierarchical namespace habilitado** (requisito para `abfss://`):

```
mastersahs002sta (Storage Account · ADLS Gen2 · germanywestcentral)
│
├── configs/                  ← Configuración del engine (1 fichero)
│   └── ingest_config/
│       └── config.json
│
├── landing/                  ← Datos crudos de origen (lo que producen los sistemas fuente)
│   ├── inventario/erp/parquet/YYYY/MM/DD/erp_inventario_HHMMSS/part-*.parquet
│   ├── meteorologia/satel/jpg/YYYY/MM/DD/satel_meteorologia_HHMMSS.jpg
│   └── ventas_online/api/json/YYYY/MM/DD/api_ventas_HHMMSS.json
│
├── checkpoints/              ← Estado interno de Spark Structured Streaming
│   ├── inventario/erp/                  ← StreamingQuery checkpoint (offsets, commit log)
│   ├── meteorologia/satel/
│   ├── ventas_online/api/
│   ├── eventhubs/sensores/
│   ├── eventhubs/eventos/
│   └── _schemas/                        ← Auto Loader schema inference state
│       ├── inventario/erp/
│       ├── meteorologia/satel/
│       └── ventas_online/api/
│
└── bronze/                   ← Capa Bronze (datos materializados como tablas Delta)
    ├── inventario/erp/                  ← _delta_log/ + part-*.parquet
    ├── meteorologia/satel/
    ├── ventas_online/api/
    ├── iot/sensores/
    └── web/eventos/
```

### Convenciones

| Aspecto | Convención |
|---|---|
| **Container por responsabilidad** | `configs/` solo guarda config, `landing/` solo datos raw, etc. |
| **Naming en `landing/`** | `<datasource>/<sistema>/<formato>/YYYY/MM/DD/[<nombre>_HHMMSS]` — permite re-procesar por ventana temporal y a Auto Loader descubrir incrementalmente |
| **Naming en `bronze/`** | `<datasource>/<dataset>/` — flatten porque es una tabla Delta única, no múltiples ficheros temporales |
| **Particionado Delta** | Declarado en `sink.partitionBy`. Para `sensores` partimos por `location` (cardinalidad baja, filtros comunes). Para `eventos_app` por `event_type`. Para `erp_inventario` por `warehouse_id` |
| **Checkpoint paths** | Misma logica que en bronze pero en el contenedor `checkpoints/`. Borrar un checkpoint = forzar reprocesamiento desde el origen |
| **Schema location Auto Loader** | Subcarpeta `_schemas/` dentro de `checkpoints/`. Spark guarda aquí la schema inferida + historial de evolución |

### Mapeo container ↔ External Location ↔ uso

| Container | External Location | Permiso run-as | Lo escribe |
|---|---|---|---|
| `configs/` | `mastersahs002sta-configs` | `READ FILES` | Operador (manualmente) |
| `landing/` | `mastersahs002sta-landing` | `READ FILES` | Sistemas fuente externos |
| `checkpoints/` | `mastersahs002sta-checkpoints` | `READ FILES, WRITE FILES` | El job (cada run) |
| `bronze/` | `mastersahs002sta-bronze` | `READ FILES, WRITE FILES, CREATE EXTERNAL TABLE` | El job (cada run) |

### Tablas Bronze materializadas en Unity Catalog

| Catálogo.Schema.Tabla | Sink path (ADLS) | Mode | Particionado |
|---|---|---|---|
| `main.bronze_inventario.erp_inventario` | `bronze/inventario/erp` | merge (`product_id`,`warehouse_id`) | `warehouse_id` |
| `main.bronze_meteorologia.satel_imagenes` | `bronze/meteorologia/satel` | append | — |
| `main.bronze_ventas.ventas_online` | `bronze/ventas_online/api` | merge (`order_id`) | — |
| `main.bronze_iot.sensores` | `bronze/iot/sensores` | append | `location` |
| `main.bronze_web.eventos_app` | `bronze/web/eventos` | append | `event_type` |
| `main.monitoring.ingestion_logs` | (managed) | append | — |

Todas son **external tables** salvo `ingestion_logs` que es managed (la crea el `DeltaLogWriter` al primer run sin path explícito → Databricks la materializa en la managed location de la schema).

---

## Configuración

### Ubicación canónica

Todas las configuraciones residen en **un único fichero JSON** en ADLS:

```
abfss://configs@mastersahs002sta.dfs.core.windows.net/ingest_config/config.json
```

La ruta está **hard-codeada** en [main.py:12-14](main.py#L12-L14) (constante `CONFIG_PATH`). No hay widgets, ni argumentos CLI, ni variables de entorno: el engine tiene una y solo una fuente de configuración. Ver [Decisiones arquitectónicas §1](#1-config-único-en-ruta-fija-sin-widgets-ni-cli).

### Formato

El fichero debe ser un **array JSON**. Cada elemento es un `PipelineConfig` completo y se ejecuta como un pipeline independiente:

```json
[
  { "pipeline_id": "erp_inventario_bronze",        "...": "..." },
  { "pipeline_id": "meteorologia_satelite_bronze", "...": "..." },
  { "pipeline_id": "ventas_online_api_bronze",     "...": "..." },
  { "pipeline_id": "sensores_iot_bronze",          "...": "..." },
  { "pipeline_id": "eventos_web_rt_bronze",        "...": "..." }
]
```

El fichero real en producción está en [docs/config/config.json](docs/config/config.json)

### Ejemplo completo (autoloader + parquet con MERGE)

```json
{
  "pipeline_id": "erp_inventario_bronze",
  "datasource": "erp",
  "dataset": "inventario",

  "source": {
    "type": "autoloader",
    "format": "cloudFiles",
    "path": "abfss://landing@mastersahs002sta.dfs.core.windows.net/inventario/erp/parquet",
    "options": {
      "cloudFiles.format": "parquet",
      "cloudFiles.schemaLocation": "abfss://checkpoints@mastersahs002sta.dfs.core.windows.net/_schemas/inventario/erp",
      "cloudFiles.rescuedDataColumn": "_rescued_data",
      "recursiveFileLookup": "true"
    },
    "schema": {
      "type": "struct",
      "fields": [
        { "name": "product_id",          "type": "string",        "nullable": false },
        { "name": "product_name",        "type": "string",        "nullable": true  },
        { "name": "stock_quantity",      "type": "long",          "nullable": true  },
        { "name": "unit_cost",           "type": "decimal(18,2)", "nullable": true  },
        { "name": "last_update",         "type": "timestamp",     "nullable": true  }
      ]
    },
    "streaming": {
      "trigger": "availableNow",
      "checkpointLocation": "abfss://checkpoints@mastersahs002sta.dfs.core.windows.net/inventario/erp"
    }
  },

  "transformations": {
    "filters": ["product_id IS NOT NULL"]
  },

  "incremental": { "enabled": true, "strategy": "autoloader" },

  "sink": {
    "catalog": "main",
    "schema": "bronze_inventario",
    "table": "erp_inventario",
    "format": "delta",
    "mode": "merge",
    "path": "abfss://bronze@mastersahs002sta.dfs.core.windows.net/inventario/erp",
    "partitionBy": ["warehouse_id"],
    "merge": { "enabled": true, "keys": ["product_id", "warehouse_id"] }
  },

  "data_quality": {
    "enabled": true,
    "expectations": [
      { "name": "not_null_product_id", "rule": "product_id IS NOT NULL", "action": "drop" },
      { "name": "non_negative_stock",  "rule": "stock_quantity >= 0",    "action": "warn" }
    ]
  },

  "logging": { "level": "INFO", "table": "main.monitoring.ingestion_logs" },
  "retry_policy": { "max_retries": 3, "backoff_seconds": 10 }
}
```

### Referencia exhaustiva de campos

#### Nivel raíz del PipelineConfig

| Campo | Tipo | Obligatorio | Descripción | Definido en |
|---|---|---|---|---|
| `pipeline_id` | string | ✓ | Identificador único del pipeline (usado en logs y `ingestion_logs`) | [pipeline_config.py:28](config/models/pipeline_config.py#L28) |
| `datasource` | string | ✓ | Dominio / sistema origen (campo libre para clasificación) | [pipeline_config.py:29](config/models/pipeline_config.py#L29) |
| `dataset` | string | ✓ | Nombre del dataset (campo libre para clasificación) | [pipeline_config.py:30](config/models/pipeline_config.py#L30) |
| `source` | object | ✓ | Discriminated union — ver §source | [source_config.py](config/models/source_config.py) |
| `transformations` | object | — | Default vacío (passthrough) | [transformation_config.py](config/models/transformation_config.py) |
| `incremental` | object | — | Default `{enabled: true, strategy: "autoloader"}` | [pipeline_config.py:14-22](config/models/pipeline_config.py#L14-L22) |
| `sink` | object | ✓ | Destino Delta — ver §sink | [sink_config.py](config/models/sink_config.py) |
| `data_quality` | object | — | Default `{enabled: true, expectations: []}` | [dq_config.py](config/models/dq_config.py) |
| `logging` | object | — | Default `{level: "INFO", table: "main.monitoring.ingestion_logs"}` | [logging_config.py:14-18](config/models/logging_config.py#L14-L18) |
| `retry_policy` | object | — | Default `{max_retries: 3, backoff_seconds: 10}` | [logging_config.py:21-25](config/models/logging_config.py#L21-L25) |

#### `source` — discriminado por `type`

| Campo común | Tipo | Obligatorio | Descripción |
|---|---|---|---|
| `source.type` | `autoloader` \| `eventhubs` | ✓ | Discriminador |
| `source.streaming.trigger` | `availableNow` \| `processingTime` | ✓ | En serverless **debe ser** `availableNow` (limitacion de suscripcion) |
| `source.streaming.checkpointLocation` | string (`abfss://`) | ✓ | Ruta única por pipeline |
| `source.streaming.processingTime` | string | condicional | Ej. `"5 seconds"`. Solo si `trigger=processingTime` (no aplica en serverless) |

Campos específicos por tipo en §[Orígenes soportados](#orígenes-soportados).

#### `sink` — destino Delta

| Campo | Tipo | Obligatorio | Descripción |
|---|---|---|---|
| `catalog` | string | ✓ | Catálogo UC (`main`) |
| `schema` | string | ✓ | Schema UC (e.g. `bronze_inventario`). Atributo Pydantic = `db_schema` para no chocar con keyword reservado |
| `table` | string | ✓ | Nombre de la tabla |
| `format` | `delta` | — | Solo Delta soportado |
| `mode` | `append` \| `merge` | ✓ | Modo de escritura |
| `path` | string | — | Si presente → tabla **externa** (recomendado). Si ausente → tabla managed |
| `partitionBy` | list[string] | — | Particionado Delta. Aplicar a columnas con cardinalidad baja-media |
| `merge.enabled` | bool | — | Default `false`. Activar para upsert |
| `merge.keys` | list[string] | condicional | Claves del MERGE. Obligatorio si `mode=merge` y `merge.enabled=true` |

#### `data_quality` — expectaciones DQ

| Campo | Tipo | Obligatorio | Descripción |
|---|---|---|---|
| `enabled` | bool | — | Default `true` |
| `expectations[].name` | string | ✓ | Identificador único — sanitizado a `_dq_<action>_<name>` |
| `expectations[].rule` | string (SQL) | ✓ | Expresión que evalúa a boolean (`true` = pasa) |
| `expectations[].action` | `drop` \| `warn` \| `fail` | ✓ | Comportamiento al no cumplir — ver [Calidad de datos](#calidad-de-datos-dq) |

#### `retry_policy`

| Campo | Tipo | Default | Descripción |
|---|---|---|---|
| `max_retries` | int ≥ 0 | 3 | Reintentos tras fallo. `0` = sin reintentos |
| `backoff_seconds` | int ≥ 1 | 10 | Pausa entre intentos (lineal, no exponencial) |

---

## Orígenes soportados

### ADLS via Auto Loader (`type: autoloader`)

Usa Spark **CloudFiles**. Auto Loader descubre archivos nuevos incrementalmente, mantiene estado de qué ha procesado en `cloudFiles.schemaLocation` (subcarpeta de `checkpoints/_schemas/`), y nunca reprocesa lo ya ingerido.

| Formato | `cloudFiles.format` | Notas |
|---|---|---|
| JSON | `json` | Soporta `inferColumnTypes`, `schemaEvolutionMode`. Útil con `multiLine: true` para JSON pretty-printed |
| Parquet | `parquet` | Schema embebido en el fichero. **No** se combina schema explícito con `cloudFiles.schemaEvolutionMode: addNewColumns` — son mutuamente excluyentes |
| Imágenes / binarios | `binaryFile` | Esquema fijo: `path`, `modificationTime`, `length`, `content` (bytes). Usar con `pathGlobFilter: "*.jpg"` |

Ruta de archivos esperada en `landing/`:

```
<datasource>/<sistema>/<formato>/<YYYY>/<MM>/<DD>/[<dataset>_<HHMMSS>]
```

Auto Loader con `recursiveFileLookup: "true"` descubre cualquier fichero bajo el path raíz declarado, así que basta apuntar a `landing/inventario/erp/parquet` y todos los `YYYY/MM/DD/...` debajo se ingieren.

#### Schema evolution

| Combinación | Comportamiento |
|---|---|
| `schema` declarado + `schemaEvolutionMode` ausente | Schema fijo. Columnas nuevas en el fichero → caen en `_rescued_data` |
| `schema` ausente + `schemaEvolutionMode: addNewColumns` | Auto Loader infiere. Columna nueva → la tabla crece sola |
| `schema` declarado + `schemaEvolutionMode: addNewColumns` | **ERROR** `CF_ADD_NEW_NOT_SUPPORTED`. No mezclar |

En este proyecto usamos schema explícito + `rescuedDataColumn` para los pipelines de Auto Loader. Si una columna nueva aparece, llega a `_rescued_data` y la podemos promover deliberadamente bumpeando el schema declarado.

### Azure Event Hubs + AVRO (`type: eventhubs`)

Consume el Event Hub a través de su **superficie Kafka** (puerto 9093 del namespace) y deserializa los mensajes AVRO.

#### Auth model

| Plano | Credencial | Detalle |
|---|---|---|
| **Data plane** (Kafka Listen) | SAS connection string del namespace, en Databricks Secrets | SASL_SSL / PLAIN con username `$ConnectionString` y password la cs. Ver [eventhubs_reader.py:36-46](infrastructure/readers/eventhubs_reader.py#L36-L46) |
| **AVRO deserializer** (camino activo) | Ninguna — schema inline en config | `from_avro(value, schema_json)` |
| **AVRO deserializer** (alternativo, sin SP) | AAD vía `DefaultAzureCredential` contra Azure Schema Registry | No funcional hoy en serverless y por falta de acceso a AD — ver [migraciones](#migraciones-pendientes) |

#### Resolución del schema — dos caminos, uno gana

El reader admite el schema por dos vías y prioriza siempre la primera ([eventhubs_reader.py:64-77](infrastructure/readers/eventhubs_reader.py#L64-L77)):

| Prioridad | Campo en config | Comportamiento | Cuándo usar |
|---|---|---|---|
| 1 | `avroSchema` | El schema viaja **inline** dentro del `config.json`. Cero llamadas AAD en runtime. | **Serverless compute, o sin acceso a Entra ID para crear un Service Principal.** Camino actualmente activo |
| 2 | `schemaRegistry` | El schema se resuelve al arranque desde Azure Schema Registry vía `DefaultAzureCredential` y se embebe en el plan de Spark | Clusters clásicos con Managed Identity, o cuando hay SP con rol `Schema Registry Reader` |



#### Bloque de configuración completo

```json
{
  "type": "eventhubs",
  "namespace": "lakehouse-ntic-ehns",
  "eventHub": "sensores",
  "consumerGroup": "$Default",
  "startingOffsets": "earliest",
  "connectionStringSecret": {
    "scope": "lakehouse-ntic",
    "key": "eh-sensores-listen-cs"
  },
  "schemaRegistry": {
    "group": "lakehouse-ntic-schemas",
    "name": "SensorReading",
    "version": 1
  },
  "avroSchema": {
    "type": "record",
    "name": "SensorReading",
    "namespace": "com.lakehouse.ntic",
    "fields": [
      { "name": "sensor_id",     "type": "string" },
      { "name": "timestamp",     "type": "string" },
      { "name": "temperature",   "type": "double" },
      { "name": "humidity",      "type": "double" },
      { "name": "soil_moisture", "type": "double" },
      { "name": "location",      "type": "string" }
    ]
  },
  "options": { "maxOffsetsPerTrigger": "50000" },
  "streaming": {
    "trigger": "availableNow",
    "checkpointLocation": "abfss://checkpoints@mastersahs002sta.dfs.core.windows.net/eventhubs/sensores"
  }
}
```

| Campo | Tipo | Obligatorio | Descripción |
|---|---|---|---|
| `namespace` | string | ✓ | Event Hubs Namespace. Bootstrap = `<namespace>.servicebus.windows.net:9093` |
| `eventHub` | string | ✓ | Nombre del Event Hub (= topic en Kafka) |
| `consumerGroup` | string | — | Default `$Default` |
| `startingOffsets` | `earliest` \| `latest` | — | Default `latest`. Solo aplica en **primera ejecución** sin checkpoint. Ver [decisión §5](#5-startingoffsets-earliest-en-backfill) |
| `connectionStringSecret` | object | ✓ | `{ scope, key }` del secret con la SAS Listen connection string |
| `avroSchema` | object | condicional | Schema AVRO inline. **Gana** si está. Obligatorio si no hay `schemaRegistry` |
| `schemaRegistry.group` | string | condicional | Schema group en Azure Schema Registry |
| `schemaRegistry.name` | string | condicional | Nombre del schema |
| `schemaRegistry.version` | int ≥ 1 | condicional | Versión pinneada |
| `options` | object | — | Pasa `kafka.*` extra. **No** sobreescribir `kafka.security.protocol`, `kafka.sasl.*`, ni `kafka.bootstrap.servers`: los gestiona el reader |
| `streaming.trigger` | `availableNow` | ✓ | En serverless, **debe ser** `availableNow`, en culster tradicional `processingTime='X seconds/minutes'`|

#### Columnas de metadata preservadas

Auto-añadidas por el reader ([eventhubs_reader.py:79-99](infrastructure/readers/eventhubs_reader.py#L79-L99)):

| Columna | Origen Kafka | Uso |
|---|---|---|
| `_eh_key` | `key` (cast a string) | Útil para deduplicar o particionar |
| `_eh_event_hub` | `topic` | Nombre del event hub |
| `_eh_partition` | `partition` | Trazabilidad |
| `_eh_offset` | `offset` | Trazabilidad — orden absoluto dentro de la partición |
| `_eh_timestamp` | `timestamp` | Cuándo Event Hubs recibió el mensaje |

#### Productor 

Se generan datos sinteticos a los event hubs correspondientes haciendo uso del script [docs/config/NticProducer.py](docs/config/NticProducer.py)

#### Restricción crítica: trigger en serverless

Serverless compute solo admite triggers que terminan: `AvailableNow` y `Once`. Triggers continuos (`ProcessingTime`, `Continuous`) requieren un Job Cluster clásico. Por eso `sensores` y `eventos`, aunque sean topics Kafka, están configurados con `availableNow`.

Cada ejecución del job sobre Event Hubs:

1. Lee todas las offsets pendientes entre el último checkpoint y la última offset disponible.
2. Las decodifica, transforma y escribe a Delta.
3. Termina.


---

## Transformaciones

Las transformaciones se aplican en este orden fijo ([pipeline_factory.py:_transformer()](application/pipeline_factory.py)):

```
SchemaTransformer → ColumnTransformer → FilterTransformer → DQTransformer
```

### `SchemaTransformer`

Enforza tipos del schema declarado en `source.schema` (cuando aplica). Para Event Hubs el AVRO ya impone tipos; este transformer es no-op. Definido en [schema_transformer.py](infrastructure/transformers/schema_transformer.py).

### `ColumnTransformer` — `transformations.select` / `rename` / `casts`

```json
"transformations": {
  "select": ["order_id", "customer_id", "order_timestamp"],
  "rename": { "order_id": "id", "order_timestamp": "created_at" },
  "casts":  { "created_at": "timestamp", "amount": "decimal(18,2)" }
}
```

Orden lógico (atención al gotcha):

1. `select` usa nombres **originales** (pre-rename).
2. `rename` produce los nuevos nombres.
3. `casts` usa los nombres **post-rename**.

Tipos soportados por `schema_utils.string_to_spark_type` ([utils/schema_utils.py:29-48](utils/schema_utils.py#L29-L48)):

```
string, integer, long, double, float, boolean,
timestamp, timestamp_ntz, date, binary,
short, byte, decimal(p,s)
```

### `FilterTransformer` — `transformations.filters`

Expresiones SQL aplicadas con semántica AND:

```json
"filters": ["created_at IS NOT NULL", "amount > 0"]
```

Equivale a `df.filter("created_at IS NOT NULL AND amount > 0")`.

### `DQTransformer` — expectations de calidad

Ver [Calidad de datos](#calidad-de-datos-dq) abajo.

---

## Calidad de datos (DQ)

```json
"data_quality": {
  "enabled": true,
  "expectations": [
    { "name": "not_null_id",  "rule": "id IS NOT NULL",          "action": "drop" },
    { "name": "valid_amount", "rule": "amount >= 0",             "action": "warn" },
    { "name": "known_status", "rule": "status IN ('A','B','C')", "action": "fail" }
  ]
}
```

### Acciones disponibles

| Acción | Comportamiento | Cuándo usar |
|---|---|---|
| `drop` | Filas que **no** cumplen se eliminan antes de escribir | Datos malformados esperados (ruido a filtrar) |
| `warn` | Filas que fallan se cuentan y loguean. **No** se eliminan. Se materializa una columna `_dq_warn_<name>` con `true`/`false` | Alertas sobre anomalías sin bloquear ingestión |
| `fail` | Si **alguna** fila viola la regla, el micro-batch lanza excepción → pipeline falla → retry | Invariantes críticos de negocio |

### Mecánica interna

- `DQTransformer` añade columnas booleanas al DataFrame para `warn` y `fail` (no para `drop`, que filtra in-place).
- En `foreachBatch`, antes del write Delta, `_enforce_dq` ([base_delta_writer.py:_enforce_dq](infrastructure/writers/base_delta_writer.py)) cuenta las columnas `_dq_fail_*` y `_dq_warn_*`:
  - Si hay alguna `_dq_fail_* = true` → `raise` (el batch falla, propaga a Spark, RetryHandler intenta de nuevo).
  - Si hay `_dq_warn_* > 0` → log a stdout (no falla).
- El conteo usa `.count()` sobre el micro-batch (DataFrame estático en `foreachBatch`) — coste de un job adicional por batch.

### Nombrado de columnas

`_dq_<action>_<sanitized_name>` — el `name` se sanitiza reemplazando cualquier carácter no alfanumérico por `_` para que sea un identificador Spark válido (e.g. `check-amount.value` → `_dq_warn_check_amount_value`).

---

## Escritura Delta

### Append (`mode: append`)

Cada micro-batch se escribe con `saveAsTable(..., mode="append")`. Compatible con `partitionBy`. La tabla se crea automáticamente en el primer batch. Definido en [delta_append_writer.py](infrastructure/writers/delta_append_writer.py).

### Merge / Upsert (`mode: merge`, `merge.enabled: true`)

Usa `MERGE INTO` de Delta Lake. En el **primer batch** crea la tabla (porque MERGE requiere que exista). A partir del segundo, aplica:

```sql
MERGE INTO target
USING source ON target.<key1> = source.<key1> AND target.<key2> = source.<key2>
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

Claves compuestas:

```json
"merge": { "enabled": true, "keys": ["order_id", "tenant_id"] }
```

Definido en [delta_merge_writer.py](infrastructure/writers/delta_merge_writer.py).

### Idempotencia

| Caso | Garantía |
|---|---|
| Re-ejecutar el job sin nuevos datos | No-op (Auto Loader / Kafka avanzan offsets, no hay nuevos files/messages para procesar) |
| Re-ejecutar tras fallo a mitad de batch | Spark Structured Streaming garantiza exactly-once por la combinación checkpoint + foreachBatch idempotente (en MERGE) o append idempotente por offset (en AvailableNow + Kafka) |
| Re-procesar todo desde cero | Borrar checkpoint + `startingOffsets: earliest` para EH, o borrar `_schemas/` + checkpoint para Auto Loader. Ver [Operaciones § Reset](#1-reprocesar-desde-cero-reset-completo) |
| Cambiar el schema | Bumpear el `avroSchema` en config (para EH) o el `schema.fields` (para Auto Loader). En MERGE, columnas nuevas requieren `spark.databricks.delta.schema.autoMerge.enabled` (ya activado a nivel cluster recomendado) |

### Destino Unity Catalog

El nombre completo de la tabla se resuelve como propiedad computada en [sink_config.py:28-31](config/models/sink_config.py#L28-L31):

```
{sink.catalog}.{sink.schema}.{sink.table}
→ main.bronze_inventario.erp_inventario
```

---

## Observabilidad

### Tabla `main.monitoring.ingestion_logs`

Creada automáticamente en el primer pipeline ejecutado por [delta_log_writer.py](observability/delta_log_writer.py).

| Columna | Tipo | Descripción |
|---|---|---|
| `pipeline_id` | STRING | ID del pipeline |
| `dataset` | STRING | Nombre del dataset |
| `timestamp` | TIMESTAMP | Inicio de ejecución (UTC) |
| `status` | STRING | `SUCCESS` \| `FAILED` \| `PARTIAL` |
| `records_processed` | BIGINT | Total de registros leídos por `MetricsCollector` |
| `execution_time_ms` | BIGINT | Duración total en ms |
| `error_message` | STRING | Mensaje de error si `status=FAILED` (vacío si SUCCESS) |

### Posterior a ejecuciones - Vista de UI

![Arquitectura Lakehouse](docs/img/ingestion_logs.png)


### Consultas útiles

```sql
-- Últimas 24h por pipeline
SELECT pipeline_id, status, records_processed, execution_time_ms, timestamp
FROM main.monitoring.ingestion_logs
WHERE timestamp >= NOW() - INTERVAL 1 DAY
ORDER BY timestamp DESC;

-- Tasa de fallo por pipeline
SELECT pipeline_id,
       COUNT(*) AS total_runs,
       SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS failures,
       ROUND(AVG(execution_time_ms) / 1000, 1) AS avg_duration_sec
FROM main.monitoring.ingestion_logs
GROUP BY pipeline_id;

-- Trazabilidad de un día concreto
SELECT pipeline_id, status, records_processed, error_message
FROM main.monitoring.ingestion_logs
WHERE DATE(timestamp) = CURRENT_DATE
ORDER BY timestamp;
```

### Logs estructurados en stdout

Visibles en **Databricks Job run → Driver logs → stdout**:

```
2026-05-16 13:14:24 INFO  ingestion_engine.erp_inventario_bronze | Pipeline starting | pipeline_id=erp_inventario_bronze dataset=inventario source_type=autoloader trigger=availableNow sink=main.bronze_inventario.erp_inventario
2026-05-16 13:14:58 INFO  ingestion_engine.erp_inventario_bronze | Pipeline completed | pipeline_id=erp_inventario_bronze records_processed=5 execution_time_ms=33470
2026-05-16 13:14:58 INFO  ingestion_engine.erp_inventario_bronze | PIPELINE_RESULT {"pipeline_id":"erp_inventario_bronze","dataset":"inventario","timestamp":"2026-05-16T13:14:24+00:00","status":"SUCCESS","records_processed":5,"execution_time_ms":33470,"error_message":""}
```
![Ejemplo de Output](docs/img/stdout.png)

La línea `PIPELINE_RESULT` es JSON parseable — útil para ingerir los logs en otra herramienta de monitorización si se quisiera.

### `MetricsCollector`

`StreamingQueryListener` ([metrics_collector.py](observability/metrics_collector.py)) que acumula `numInputRows` en **todos** los micro-batches. Reemplaza el fallback de `query.recentProgress` (que en Spark Connect / serverless está limitado a los últimos N progresses, con N variable) con un conteo exacto.

Se registra una vez en `main()` antes del primer pipeline y se desregistra al final, vía [main.py:23,32](main.py#L23). Su contador se inyecta en cada `Pipeline` como `record_counter` callable — ver [pipeline_factory.py:38-46](application/pipeline_factory.py#L38-L46).

---

## Prerrequisitos de infraestructura

Esta sección documenta exactamente qué hay que tener creado en Azure y Databricks **antes** de subir el wheel y lanzar el job.

### Azure

#### 1. Storage Account ADLS Gen2

- Nombre: `mastersahs002sta` (germanywestcentral)
- **Hierarchical namespace** debe estar habilitado (requisito de `abfss://`)
- Contenedores:
  - `configs/` — para el `config.json` del engine
  - `landing/` — para datos crudos producidos por sistemas fuente
  - `checkpoints/` — para estado interno de Spark Streaming
  - `bronze/` — para tablas Delta materializadas

#### 2. Event Hubs Namespace

- Nombre: `lakehouse-ntic-ehns`
- **Tier Standard o superior** (Basic NO expone superficie Kafka ni Schema Registry)
- Event Hubs creados dentro: `sensores`, `eventos`
- Schema group: `lakehouse-ntic-schemas` (Azure Portal → namespace → Schema Registry → New schema group, compatibility `Backward` o `None`)
- Schemas registrados como versión 1: `SensorReading` (namespace `com.lakehouse.ntic`), `CustomerEvent` (mismo namespace) [esquemas en docs/config/AvroSchemas/](docs/config/AvroSchemas/)
- Shared Access Policy a nivel **namespace** con permiso `Listen` — su connection string se guarda en Databricks Secrets

#### 3. Key Vault (backing del Databricks Secret Scope)

- Nombre: `lakehouse-ntic-kv` (germanywestcentral)
- Modo de permisos: RBAC o Access Policies (cualquiera vale)
- **Permisos al SP global de Azure Databricks** (`appid = 2ff814a6-3304-4ab8-85cb-cd0e6f879c1d`, `oid = b240b2b1-03a3-47a1-a55f-b2d06f6afe79`):
  - RBAC: rol `Key Vault Secrets User`
  - Access Policy: `Get` + `List` sobre secrets

  ```bash
  # Si KV está en modo RBAC:
  az role assignment create \
    --role "Key Vault Secrets User" \
    --assignee-object-id b240b2b1-03a3-47a1-a55f-b2d06f6afe79 \
    --assignee-principal-type ServicePrincipal \
    --scope $(az keyvault show --name lakehouse-ntic-kv --query id -o tsv)

  # Si KV está en Access Policies:
  az keyvault set-policy --name lakehouse-ntic-kv \
    --object-id b240b2b1-03a3-47a1-a55f-b2d06f6afe79 \
    --secret-permissions get list
  ```

- Secrets creados:
  - `eh-sensores-listen-cs` — connection string SAS Listen del namespace
  - `eh-eventos-listen-cs`  — idem (puede ser la misma o una distinta con scope a un solo hub)

#### 4. Access Connector for Azure Databricks (Managed Identity para ADLS)

- Recurso `Microsoft.Databricks/accessConnectors` en el mismo RG / región que el workspace
- Su Managed Identity debe tener `Storage Blob Data Contributor` sobre el storage account `mastersahs002sta`
- Este Access Connector es el que el Storage Credential de Unity Catalog usará para autenticar contra ADLS

### Databricks (Unity Catalog)

#### 5. Storage Credential

Une el Access Connector con UC. Apunta a la Managed Identity del Access Connector:

```sql
CREATE STORAGE CREDENTIAL `mastersahs002sta-mi`
  WITH AZURE_MANAGED_IDENTITY
  '/subscriptions/<sub-id>/resourceGroups/<rg>/providers/Microsoft.Databricks/accessConnectors/<connector-name>';
```

#### 6. External Locations

Una por contenedor — sin ellos, serverless no puede leer/escribir `abfss://`:

```sql
CREATE EXTERNAL LOCATION `mastersahs002sta-configs`
  URL 'abfss://configs@mastersahs002sta.dfs.core.windows.net/'
  WITH (STORAGE CREDENTIAL `mastersahs002sta-mi`);

CREATE EXTERNAL LOCATION `mastersahs002sta-landing`
  URL 'abfss://landing@mastersahs002sta.dfs.core.windows.net/'
  WITH (STORAGE CREDENTIAL `mastersahs002sta-mi`);

CREATE EXTERNAL LOCATION `mastersahs002sta-checkpoints`
  URL 'abfss://checkpoints@mastersahs002sta.dfs.core.windows.net/'
  WITH (STORAGE CREDENTIAL `mastersahs002sta-mi`);

CREATE EXTERNAL LOCATION `mastersahs002sta-bronze`
  URL 'abfss://bronze@mastersahs002sta.dfs.core.windows.net/'
  WITH (STORAGE CREDENTIAL `mastersahs002sta-mi`);
```

#### 7. Schemas en Unity Catalog

```sql
CREATE CATALOG IF NOT EXISTS main;

CREATE SCHEMA IF NOT EXISTS main.bronze_inventario;
CREATE SCHEMA IF NOT EXISTS main.bronze_meteorologia;
CREATE SCHEMA IF NOT EXISTS main.bronze_ventas;
CREATE SCHEMA IF NOT EXISTS main.bronze_iot;
CREATE SCHEMA IF NOT EXISTS main.bronze_web;
CREATE SCHEMA IF NOT EXISTS main.monitoring;
```


#### 8. Secret Scope

```bash
# Crear el scope (una sola vez, KV-backed o Databricks-native)
databricks secrets create-scope lakehouse-ntic \
  --scope-backend-type AZURE_KEYVAULT \
  --resource-id "/subscriptions/<sub>/resourceGroups/<rg>/providers/Microsoft.KeyVault/vaults/lakehouse-ntic-kv" \
  --dns-name "https://lakehouse-ntic-kv.vault.azure.net/"

# Los secrets `eh-sensores-listen-cs` y `eh-eventos-listen-cs`
# se gestionan directamente en Azure Key Vault — Databricks solo los proxy-ea
```

### Checklist consolidado

| # | Recurso | Verificar |
|---|---|---|
| 1 | Storage Account `mastersahs002sta` con contenedores `configs/`, `landing/`, `checkpoints/`, `bronze/` | `az storage container list --account-name mastersahs002sta -o table` |
| 2 | EH Namespace `lakehouse-ntic-ehns` con event hubs `sensores`, `eventos` y schema group `lakehouse-ntic-schemas` | Azure Portal |
| 3 | KV `lakehouse-ntic-kv` con secrets + permiso al SP de Databricks | `az keyvault secret list --vault-name lakehouse-ntic-kv` |
| 4 | Access Connector con `Storage Blob Data Contributor` sobre el SA | `az role assignment list --scope <sa-id>` |
| 5 | Storage Credential `mastersahs002sta-mi` en UC | `SHOW STORAGE CREDENTIALS` |
| 6 | 4 External Locations en UC | `SHOW EXTERNAL LOCATIONS` |
| 7 | 6 Schemas creados en `main` | `SHOW SCHEMAS IN main` |
| 8 | Secret scope `lakehouse-ntic` con dos secrets visibles | `databricks secrets list-secrets lakehouse-ntic` |

---

## Despliegue end-to-end

### 1. Build del wheel

```powershell
cd ingestion_engine
python -m build --wheel
```

Resultado: `dist/ingestion_engine-1.0.0-py3-none-any.whl`.


### 2. Upload de artefacto

Subir el wheel a databricks ya sea al workspace o a un volumen por ejemplo:
```
dbfs:/Volumes/main/artifacts/wheels/ingestion_engine-1.0.0-py3-none-any.whl --overwrite
```

### 3. Definición del Job

![Definición del Job](docs/img/job_definition.png)
![Definición del enviroment](docs/img/env_definition.png)

#### Notas críticas sobre la job spec

| Campo | Valor correcto | Por qué |
|---|---|---|
| `package_name` | `ingestion_engine` | Es el **nombre de distribución del wheel** (`[project] name` en pyproject), NO un módulo importable |
| `entry_point` | `ingestion_engine` | Es el **nombre del console script** en `[project.scripts]`, NO el nombre de la función |


## Operaciones comunes

### 1. Reprocesar desde cero (reset completo)

Caso de uso: el schema cambió, los datos están corruptos, o quieres re-backfill un período. Borra tablas + checkpoints + datos en bronze. **Preserva** `main.monitoring.ingestion_logs`.

```python
# RESET — ejecutar en notebook
tables = [
    "main.bronze_inventario.erp_inventario",
    "main.bronze_meteorologia.satel_imagenes",
    "main.bronze_ventas.ventas_online",
    "main.bronze_iot.sensores",
    "main.bronze_web.eventos_app",
]
for t in tables:
    spark.sql(f"DROP TABLE IF EXISTS {t}")

checkpoints = [
    "abfss://checkpoints@mastersahs002sta.dfs.core.windows.net/inventario/erp",
    "abfss://checkpoints@mastersahs002sta.dfs.core.windows.net/meteorologia/satel",
    "abfss://checkpoints@mastersahs002sta.dfs.core.windows.net/ventas_online/api",
    "abfss://checkpoints@mastersahs002sta.dfs.core.windows.net/eventhubs/sensores",
    "abfss://checkpoints@mastersahs002sta.dfs.core.windows.net/eventhubs/eventos",
    "abfss://checkpoints@mastersahs002sta.dfs.core.windows.net/_schemas/inventario/erp",
    "abfss://checkpoints@mastersahs002sta.dfs.core.windows.net/_schemas/meteorologia/satel",
    "abfss://checkpoints@mastersahs002sta.dfs.core.windows.net/_schemas/ventas_online/api",
]
for p in checkpoints:
    try:
        dbutils.fs.rm(p, recurse=True)
    except Exception:
        pass

bronze_paths = [
    "abfss://bronze@mastersahs002sta.dfs.core.windows.net/inventario/erp",
    "abfss://bronze@mastersahs002sta.dfs.core.windows.net/meteorologia/satel",
    "abfss://bronze@mastersahs002sta.dfs.core.windows.net/ventas_online/api",
    "abfss://bronze@mastersahs002sta.dfs.core.windows.net/iot/sensores",
    "abfss://bronze@mastersahs002sta.dfs.core.windows.net/web/eventos",
]
for p in bronze_paths:
    try:
        dbutils.fs.rm(p, recurse=True)
    except Exception:
        pass
```

Luego, para Event Hubs específicamente, confirma que `startingOffsets: "earliest"` en el config y resube. Sin esto, tras borrar checkpoint pero con `latest`, Spark vuelve a posicionarse al final y consume 0.

### 2. Reprocesar UN solo pipeline

Igual que arriba pero limitado a las rutas del pipeline en cuestión. Por ejemplo, para resetear solo `sensores`:

```python
spark.sql("DROP TABLE IF EXISTS main.bronze_iot.sensores")
dbutils.fs.rm("abfss://checkpoints@mastersahs002sta.dfs.core.windows.net/eventhubs/sensores", recurse=True)
dbutils.fs.rm("abfss://bronze@mastersahs002sta.dfs.core.windows.net/iot/sensores",          recurse=True)
```

### 3. Añadir un nuevo pipeline

1. Edita `../configs/config.json` localmente — añade un elemento más al array.
2. Valida con los tests locales (uno de ellos parsea el `config.json` real):
   ```powershell
   cd ingestion_engine
   pytest tests/ -v
   ```
3. Crea el schema en UC si no existe:
   ```sql
   CREATE SCHEMA IF NOT EXISTS main.bronze_<nuevo_dominio>;
   GRANT USE SCHEMA, CREATE TABLE, CREATE EXTERNAL TABLE
     ON SCHEMA main.bronze_<nuevo_dominio> TO `<run-as>`;
   ```
4. Sube el `config.json`:
5. Lanza el job. No hace falta rebuildear el wheel.

### 4. Bumpear la versión de un schema AVRO

1. El productor registra v2 en Schema Registry.
2. Actualiza en el `config.json` del pipeline correspondiente:
   - `schemaRegistry.version: 2` (metadato)
   - `avroSchema` (el contenido real que usa el reader)
3. Sube el config. El próximo run consume con el nuevo schema.

Si el cambio no es backward-compatible, considera resetear el checkpoint para evitar mezclar versiones.

### 5. Cambiar partition keys o merge keys

Estos cambios requieren reset porque Delta no permite re-particionar in-place y el MERGE depende del schema de la tabla.

1. Edita el config con las nuevas keys.
2. Ejecuta el reset del pipeline (§2 de arriba).
3. Sube config y relanza job.


## Decisiones arquitectónicas


### 1. Config único en ruta fija, sin widgets ni CLI

**Decisión**: Un solo `config.json` en una ruta ADLS hard-codeada ([main.py:12-14](main.py#L12-L14)). Sin widgets de notebook, sin CLI args, sin env vars.

**Por qué**: Los jobs ejecutados como Python Task no pueden pasar args fácilmente y los Notebook Tasks con widgets son frágiles (errores tipográficos invisibles, dependencia de la UI). Un solo fichero en una sola ruta = una sola cosa que puede ir mal y trivial de auditar.

**Coste**: Si quisieras ejecutar el engine sobre múltiples configs distintos en paralelo, tendrías que duplicar `main.py`. Aceptable hoy — todos los pipelines productivos viven en el mismo fichero.

### 2. Ejecutar pipelines secuencialmente con fallos aislados

**Decisión**: `main()` itera la lista de configs y ejecuta uno tras otro. Si uno falla tras agotar reintentos, se loguea el fallo, se continúa con los siguientes, y al final `SystemExit` con todos los fallos enumerados ([main.py:24-37](main.py#L24-L37)).

**Por qué**: Permite que un problema transitorio con Event Hubs no bloquee la ingestión de los ficheros parquet de inventario. El sistema sigue funcionando parcialmente y los alerts indican exactamente qué falló.

**Coste**: No hay paralelismo entre pipelines. En la práctica, con AvailableNow, el tiempo total agregado es de minutos (no horas) — no merece la pena complicarlo con threading/multiprocess.

### 3. AVRO inline en config en lugar de Schema Registry

**Decisión actual**: `avroSchema` viaja inline en `config.json`. El campo `schemaRegistry` queda como metadato documental sin uso en runtime.

**Por qué**: No se tiene acceso a Entra ID para crear un Service Principal. `DefaultAzureCredential` en serverless no resuelve (no hay IMDS, no hay env vars, no hay SP). Azure Schema Registry **solo** acepta AAD — no hay alternativa SAS. Inline schema es la única vía operativa.

**Coste**: Dos copias del schema (registrada en Azure y en config). Riesgo de drift.

- Una vez se tenga SP, migrar es: borrar `avroSchema` del config + extender el reader ~5 líneas para usar `ClientSecretCredential` ([eventhubs_reader.py:74-93](infrastructure/readers/eventhubs_reader.py#L74-L93) ya tiene el shape).

### 4. Trigger `availableNow` para todo (incluyendo Event Hubs)

**Decisión**: Todos los pipelines, incluso los de Kafka/EH, usan `trigger: availableNow`.

**Por qué**: Serverless compute **no admite** triggers continuos (`processingTime`, `Continuous`). Solo `availableNow` y `Once`. 

**Coste**: En el futuro hay que mover el job a un Job Cluster clásico — solo requiere cambiar `availableNow` → `processingTime` en el config, sin cambios de código.

### 5. `startingOffsets: earliest` en backfill

**Lección aprendida**: `startingOffsets` solo aplica en la **primera ejecución** sin checkpoint. Una vez Spark commitea offsets en el checkpoint, esa opción se ignora. Por eso:

- **Backfill inicial**: `earliest` (lee desde el inicio del retention del Event Hub).
- **Steady state**: irrelevante — el checkpoint manda.
- **Si cambias `latest` → `earliest` en un pipeline en producción**: el cambio NO surte efecto. Hay que **borrar el checkpoint** para que se considere "primera ejecución" otra vez.

### 6. Loader BOM-tolerant y `collect+join` para leer el config

**Lección aprendida (dos bugs distintos)**:

a) Editores de Windows pueden añadir BOM UTF-8 (`﻿`) al inicio del JSON. `json.loads` falla con "Expecting value: line 1 column 2 (char 1)". El loader hace `lstrip("﻿￾")` antes de parsear ([loader.py:71-72](config/loader.py#L71-L72)).

b) `spark.read.option("wholetext", "true").text(path).first()` **no respeta** `wholetext` consistentemente en DBR 17.x serverless — se comporta como modo por defecto (una fila por línea) y `.first()` devuelve solo la primera línea (`"["`). El loader hace `.collect()` + `"\n".join(...)` que es robusto a ambos modos ([loader.py:69-72](config/loader.py#L69-L72)).

### 7. `kafkashaded` para el LoginModule en EH

**Lección aprendida**: Databricks empaqueta su propio fork del Kafka connector bajo el prefijo `kafkashaded.org.apache.kafka.*` para evitar conflictos con `kafka-clients` que el usuario pudiera traer. Las opciones (`kafka.bootstrap.servers`, etc.) usan los nombres normales, pero **referencias a clases por FQN dentro de strings** — como el `LoginModule` en el JAAS config — deben usar el prefijo shadeado.

Sin esto, el ClassLoader lanza `No LoginModule found for org.apache.kafka.common.security.plain.PlainLoginModule`. Ver [eventhubs_reader.py:31-32](infrastructure/readers/eventhubs_reader.py#L31-L32).

### 8. Tests minimalistas, validación real en cluster

**Decisión**: Suite de tests deliberadamente mínima (12 tests, ~0.7 s). Pure Pydantic + orquestación mockeada. Sin Spark fixtures, sin Delta jars, sin JDK requerido.

**Por qué**: Los readers/writers reales se validan en el cluster. Mockear Auto Loader, Kafka source, Delta merge, foreachBatch, etc. cuesta mucho a cambio de muy poca señal — la mayoría de bugs reales aparecen en interacción con Azure/UC, no en lógica Python.

**Lo que SÍ se testea**: parseo Pydantic del config (incluido el `config.json` real), `Pipeline.run` flow con mocks (success + failure path), `RetryHandler` con `time.sleep` patcheado.

### 9. Wheel package_name vs entry_point

**Lección aprendida**:

- `package_name` en la job spec = **nombre de distribución** del wheel (de `[project] name` en pyproject), NO el nombre del módulo importable. Aquí es `ingestion_engine`.
- `entry_point` = nombre del **console script** en `[project.scripts]`, NO el nombre de la función. Aquí también es `ingestion_engine` (porque [pyproject.toml:15-16](pyproject.toml#L15-L16) define `ingestion_engine = "main:main"`).
- Sin `[tool.setuptools] py-modules = ["main"]` en pyproject, `main.py` no se incluye en el wheel y el entry point falla resolviendo `main:main`.

---

## Migraciones pendientes

Cosas que harán falta cuando cambien las condiciones organizativas. Documentadas para no perderlas.

### 1. Activar Azure Schema Registry cuando haya SP

Cuando el equipo consiga un Service Principal con acceso a Entra ID:

1. **Crear SP en Azure AD** con un client secret.
2. **Asignar rol** `Schema Registry Reader` al SP sobre el namespace `lakehouse-ntic-ehns`.
3. **Subir credenciales** al secret scope:
   ```bash
   databricks secrets put-secret lakehouse-ntic sp-tenant-id     --string-value "<tenant-guid>"
   databricks secrets put-secret lakehouse-ntic sp-client-id     --string-value "<app-id>"
   databricks secrets put-secret lakehouse-ntic sp-client-secret --string-value "<secret>"
   ```
4. **Extender el reader** ([eventhubs_reader.py:83-87](infrastructure/readers/eventhubs_reader.py#L83-L87)) para construir `ClientSecretCredential` en lugar de `DefaultAzureCredential` cuando `schemaRegistry.credential` está presente. El modelo Pydantic [SchemaRegistryRef + ServicePrincipalRef](config/models/source_config.py) ya soporta el campo, solo falta el wiring en el reader.
5. **Borrar `avroSchema`** de cada pipeline EH del `config.json` — sin él, el reader cae al camino Schema Registry.

### 2. Migrar a Job Cluster clásico

Si en el futuro hay acceso para crear clusters:

1. **Crear un Job Cluster** con la Managed Identity del Access Connector como identidad del cluster.
2. **Cambiar la job spec** de `environments` a `job_clusters` + `libraries` clásicas.
3. **Cambiar el trigger** en config: `availableNow` → `processingTime`, añadir `processingTime: "X seconds"`.

El código del reader no requiere cambios.

---

## Desarrollo local y tests

### Tests

La suite es deliberadamente **mínima** (12 tests, ~0.7 s) y cubre lo único que aporta valor sin Databricks: validación del contrato Pydantic + orquestación del `Pipeline`/`RetryHandler` con todo Spark mockeado.

```bash
# Desde la raíz del repo
cd ingestion_engine
python -m venv .venv && .\.venv\Scripts\Activate.ps1     # Windows
# o:  python -m venv .venv && source .venv/bin/activate  # Linux/macOS

# pyspark y delta-spark son necesarios solo para los imports en tiempo de
# módulo; los tests NO arrancan SparkSession (no necesitas JDK ni winutils).
pip install pytest pydantic pyspark==4.0.0 delta-spark==4.0.0

pytest tests/ -v
```

Salida esperada:

```
tests/unit/test_config.py ........ 7 passed
tests/unit/test_pipeline.py ...... 5 passed
============================== 12 passed in 0.7s ==============================
```

### Validar el `config.json` real sin ejecutar el pipeline

```python
from config.loader import ConfigLoader

configs = ConfigLoader.load_multi("docs/config/config.json")
for c in configs:
    print(c.pipeline_id, "→", c.sink.full_table_name)
```

---
## Estado final de tablas tras ejecucion del Job



### `main.bronze_inventario.erp_inventario`

![erp_inventario](docs/img/erp_inventario.png)

### `main.bronze_meteorologia.satel_imagenes`

![meteorologia_satelite](docs/img/satel_img.png)

### `main.bronze_ventas.ventas_online`

![ventas_online](docs/img/ventas_online.png)

### `main.bronze_iot.sensores`

![sensores_iot](docs/img/iot_sensors.png)

### `main.bronze_web.eventos_app`

![eventos_web_rt](docs/img/web_app.png)

