"""Smoke tests for Pipeline orchestration and RetryHandler — all Spark mocked."""
from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from application.pipeline import Pipeline
from application.retry_handler import RetryHandler
from config.loader import ConfigLoader
from config.models.logging_config import RetryPolicyConfig
from domain.interfaces.logger import PipelineLogger
from domain.interfaces.reader import Reader
from domain.interfaces.transformer import Transformer
from domain.interfaces.writer import Writer
from domain.models.pipeline_result import PipelineStatus
from tests.conftest import AUTOLOADER_CONFIG


@pytest.fixture
def config():
    return ConfigLoader.load_from_dict(AUTOLOADER_CONFIG)


def _build_pipeline(config, *, reader_exc: Exception | None = None):
    reader = MagicMock(spec=Reader)
    if reader_exc:
        reader.read.side_effect = reader_exc
    else:
        reader.read.return_value = MagicMock()

    transformer = MagicMock(spec=Transformer)
    transformer.transform.side_effect = lambda df, _cfg: df

    query = MagicMock()
    query.awaitTermination.return_value = None
    query.recentProgress = [{"numInputRows": 100}, {"numInputRows": 50}]
    query.id = "test-query-uuid"

    writer = MagicMock(spec=Writer)
    writer.write.return_value = query

    logger = MagicMock(spec=PipelineLogger)
    return Pipeline(config, reader, transformer, writer, logger), logger


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------

def test_pipeline_success_path(config):
    pipeline, logger = _build_pipeline(config)
    result = pipeline.run(MagicMock())
    assert result.status == PipelineStatus.SUCCESS
    assert result.records_processed == 150
    logger.persist_result.assert_called_once_with(result)


def test_pipeline_failure_persists_failed_result(config):
    pipeline, logger = _build_pipeline(config, reader_exc=RuntimeError("ADLS unreachable"))
    with pytest.raises(RuntimeError, match="ADLS unreachable"):
        pipeline.run(MagicMock())
    persisted = logger.persist_result.call_args[0][0]
    assert persisted.status == PipelineStatus.FAILED
    assert "ADLS unreachable" in persisted.error_message


# ---------------------------------------------------------------------------
# RetryHandler — time.sleep patched so tests stay fast
# ---------------------------------------------------------------------------

def _handler(max_retries: int = 3) -> RetryHandler:
    return RetryHandler(RetryPolicyConfig(max_retries=max_retries, backoff_seconds=1))


@patch("application.retry_handler.time.sleep")
def test_retry_succeeds_on_first_attempt(_):
    fn = MagicMock(return_value="ok")
    assert _handler().execute(fn) == "ok"
    fn.assert_called_once()


@patch("application.retry_handler.time.sleep")
def test_retry_recovers_after_transient_failures(_):
    fn = MagicMock(side_effect=[RuntimeError("t"), RuntimeError("t"), "ok"])
    assert _handler(max_retries=3).execute(fn) == "ok"
    assert fn.call_count == 3


@patch("application.retry_handler.time.sleep")
def test_retry_exhausts_and_raises(_):
    fn = MagicMock(side_effect=RuntimeError("persistent"))
    with pytest.raises(RuntimeError, match="persistent"):
        _handler(max_retries=2).execute(fn)
    assert fn.call_count == 3  # 1 original + 2 retries
