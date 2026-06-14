from __future__ import annotations

import re
from typing import TYPE_CHECKING

from pyspark.sql.types import (
    BinaryType,
    BooleanType,
    ByteType,
    DataType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

if TYPE_CHECKING:
    from config.models.source_config import SparkSchemaConfig


_PRIMITIVE: dict[str, DataType] = {
    "string": StringType(),
    "str": StringType(),
    "integer": IntegerType(),
    "int": IntegerType(),
    "long": LongType(),
    "bigint": LongType(),
    "double": DoubleType(),
    "float": FloatType(),
    "boolean": BooleanType(),
    "bool": BooleanType(),
    "timestamp": TimestampType(),
    "timestamp_ntz": TimestampNTZType(),
    "date": DateType(),
    "binary": BinaryType(),
    "short": ShortType(),
    "smallint": ShortType(),
    "byte": ByteType(),
    "tinyint": ByteType(),
}

_DECIMAL_RE = re.compile(r"^decimal\((\d+),\s*(\d+)\)$", re.IGNORECASE)


def string_to_spark_type(type_str: str) -> DataType:
    normalized = type_str.strip().lower()
    if normalized in _PRIMITIVE:
        return _PRIMITIVE[normalized]
    m = _DECIMAL_RE.match(normalized)
    if m:
        return DecimalType(int(m.group(1)), int(m.group(2)))
    raise ValueError(f"Unsupported Spark type: '{type_str}'")


def schema_config_to_spark_schema(config: SparkSchemaConfig) -> StructType:
    return StructType(
        [StructField(f.name, string_to_spark_type(f.type), f.nullable) for f in config.fields]
    )
