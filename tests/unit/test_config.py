"""Smoke tests for the config layer — pure Pydantic, no Spark."""
from __future__ import annotations

import copy
import json

import pytest

from config.loader import ConfigLoader
from config.models.source_config import AutoloaderSourceConfig, EventHubsSourceConfig
from tests.conftest import AUTOLOADER_CONFIG, EVENTHUBS_CONFIG


def test_autoloader_config_loads():
    config = ConfigLoader.load_from_dict(AUTOLOADER_CONFIG)
    assert isinstance(config.source, AutoloaderSourceConfig)
    assert config.sink.full_table_name == "main.bronze_test.orders"


def test_eventhubs_config_loads():
    config = ConfigLoader.load_from_dict(EVENTHUBS_CONFIG)
    assert isinstance(config.source, EventHubsSourceConfig)
    assert config.source.bootstrap_servers == "test-ehns.servicebus.windows.net:9093"
    assert config.source.schema_registry.version == 1


def test_load_multi_list(tmp_path):
    """The canonical config.json is a JSON array — this is the primary entry point."""
    path = tmp_path / "config.json"
    path.write_text(json.dumps([AUTOLOADER_CONFIG, EVENTHUBS_CONFIG]))
    configs = ConfigLoader.load_multi(str(path))
    assert len(configs) == 2


def test_unknown_source_type_raises():
    data = copy.deepcopy(AUTOLOADER_CONFIG)
    data["source"]["type"] = "ftp"
    with pytest.raises(ValueError):
        ConfigLoader.load_from_dict(data)


def test_merge_mode_requires_keys():
    data = copy.deepcopy(AUTOLOADER_CONFIG)
    data["sink"]["mode"] = "merge"
    data["sink"]["merge"] = {"enabled": True, "keys": []}
    with pytest.raises(ValueError, match="keys"):
        ConfigLoader.load_from_dict(data)


def test_real_config_file_parses():
    """The actual production config.json must parse cleanly."""
    import pathlib
    repo_root = pathlib.Path(__file__).resolve().parents[3]
    config_path = repo_root / "configs" / "config.json"
    configs = ConfigLoader.load_multi(str(config_path))
    assert len(configs) == 5
    ids = [c.pipeline_id for c in configs]
    assert "sensores_iot_bronze" in ids
    assert "eventos_web_rt_bronze" in ids
