"""Shared config dicts for the unit-test suite — no Spark fixtures."""
from __future__ import annotations

AUTOLOADER_CONFIG: dict = {
    "pipeline_id": "test_autoloader_pipeline",
    "datasource": "test",
    "dataset": "orders",
    "source": {
        "type": "autoloader",
        "path": "dbfs:/test/source/orders",
        "options": {"cloudFiles.format": "json"},
        "streaming": {
            "trigger": "availableNow",
            "checkpointLocation": "dbfs:/test/checkpoint/orders",
        },
    },
    "sink": {
        "catalog": "main",
        "schema": "bronze_test",
        "table": "orders",
        "format": "delta",
        "mode": "append",
        "merge": {"enabled": False, "keys": []},
    },
}

EVENTHUBS_CONFIG: dict = {
    "pipeline_id": "test_eventhubs_pipeline",
    "datasource": "test",
    "dataset": "events",
    "source": {
        "type": "eventhubs",
        "namespace": "test-ehns",
        "eventHub": "test.events",
        "connectionStringSecret": {"scope": "test-scope", "key": "test-cs"},
        "schemaRegistry": {
            "group": "test-group",
            "name": "TestEvent",
            "version": 1,
        },
        "streaming": {
            "trigger": "processingTime",
            "processingTime": "30 seconds",
            "checkpointLocation": "dbfs:/test/checkpoint/events",
        },
    },
    "sink": {
        "catalog": "main",
        "schema": "bronze_test",
        "table": "events",
        "format": "delta",
        "mode": "append",
        "merge": {"enabled": False, "keys": []},
    },
}
