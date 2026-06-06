"""Unit tests for MongoDB Gift Card Archive configuration models."""

from unittest.mock import MagicMock
from urllib.parse import quote_plus

import pytest

from prefect.logging import disable_run_logger

from .conftest import load_connector_module

config_module = load_connector_module("mongodb_giftcard_archive_config", "config.py")

DltPerformanceConfig = config_module.DltPerformanceConfig
MongoGiftCardArchiveConfig = config_module.MongoGiftCardArchiveConfig
MongoSourceConfig = config_module.MongoSourceConfig
SnowflakeDestination = config_module.SnowflakeDestination

pytestmark = pytest.mark.unit


class _DummyDlt:
    """Simple dlt stub to isolate global config side effects in tests."""

    def __init__(self, config: dict[str, object] | None = None) -> None:
        self.config: dict[str, object] = {} if config is None else config


def _make_config(
    *,
    monkeypatch: pytest.MonkeyPatch,
    env: str = "DEV",
    **kwargs: object,
) -> MongoGiftCardArchiveConfig:
    dummy_dlt = _DummyDlt()
    monkeypatch.setattr(config_module, "dlt", dummy_dlt)

    base_kwargs: dict[str, object] = {
        "env": env,
        "mongo_config": MongoSourceConfig(mongodb_credentials_block="mongo-block"),
        "snowflake_config": SnowflakeDestination(
            snowflake_destination_block="snowflake-block",
        ),
    }
    base_kwargs.update(kwargs)

    return MongoGiftCardArchiveConfig(**base_kwargs)


def test_dlt_performance_config_applies_all_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    performance = DltPerformanceConfig(
        extract_workers=9,
        extract_max_parallel_items=50,
        normalize_workers=2,
        load_workers=30,
        buffer_max_items=777,
        file_max_items=123,
        file_max_bytes=456,
        use_vectorized_scanner=False,
    )

    _make_config(
        monkeypatch=monkeypatch,
        env="DEV",
        log_level="DEBUG",
        delete_completed_jobs=False,
        dlt_performance=performance,
    )

    assert config_module.dlt.config["extract.workers"] == 9
    assert config_module.dlt.config["extract.max_parallel_items"] == 50
    assert config_module.dlt.config["normalize.workers"] == 2
    assert config_module.dlt.config["load.workers"] == 30
    assert config_module.dlt.config["data_writer.buffer_max_items"] == 777
    assert config_module.dlt.config["data_writer.file_max_items"] == 123
    assert config_module.dlt.config["data_writer.file_max_bytes"] == 456
    assert (
        config_module.dlt.config["destination.snowflake.use_vectorized_scanner"]
        is False
    )
    assert config_module.dlt.config["runtime.log_level"] == "DEBUG"
    assert config_module.dlt.config["normalize.parquet_normalizer.add_dlt_id"] is True
    assert (
        config_module.dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] is True
    )
    assert config_module.dlt.config["load.delete_completed_jobs"] is False


def test_config_accepts_refresh_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    config = _make_config(monkeypatch=monkeypatch, refresh_mode="drop_sources")

    assert config.refresh_mode == "drop_sources"


def test_config_defaults_to_card_collection(monkeypatch: pytest.MonkeyPatch) -> None:
    config = _make_config(monkeypatch=monkeypatch)

    assert len(config.mongo_config.collections) == 1
    assert config.mongo_config.collections[0].collection_name == "Card"


def test_config_defaults_to_giftcard_archive_database(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _make_config(monkeypatch=monkeypatch)

    assert config.mongo_config.database == "CRM_CAS_GiftCardArchive"


def test_non_prod_env_does_not_crash_outside_flow(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _make_config(monkeypatch=monkeypatch, env="DEV")

    assert config.env == "DEV"


def test_is_prod_env_true_for_prod(monkeypatch: pytest.MonkeyPatch) -> None:
    config = _make_config(monkeypatch=monkeypatch, env="PROD")

    assert config.is_prod_env is True


def test_is_prod_env_false_for_dev(monkeypatch: pytest.MonkeyPatch) -> None:
    config = _make_config(monkeypatch=monkeypatch, env="DEV")

    assert config.is_prod_env is False


def test_file_max_items_none_sets_dlt_config_to_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    performance = DltPerformanceConfig(file_max_items=None)

    _make_config(monkeypatch=monkeypatch, dlt_performance=performance)

    assert config_module.dlt.config["data_writer.file_max_items"] is None


def test_file_max_bytes_none_sets_dlt_config_to_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    performance = DltPerformanceConfig(file_max_bytes=None)

    _make_config(monkeypatch=monkeypatch, dlt_performance=performance)

    assert config_module.dlt.config["data_writer.file_max_bytes"] is None


def test_get_connection_url_returns_secret_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys

    from pydantic import SecretStr

    expected_url = "mongodb://user:pass@host:27017/?appName=test"

    # Create a mock model with the necessary attributes
    mock_model = MagicMock()
    mock_model.protocol = "mongodb"
    mock_model.db_username = "user"
    mock_model.db_password = SecretStr("pass")
    mock_model.host = "host:27017"
    mock_model.app_name = "test"

    # Create a mock models module to prevent importing the real models.py
    mock_models_module = MagicMock()
    mock_models_module.MongoDbCredentials = MagicMock(
        load=MagicMock(return_value=mock_model),
    )
    monkeypatch.setitem(sys.modules, "models", mock_models_module)

    config = _make_config(
        monkeypatch=monkeypatch,
        mongo_config=MongoSourceConfig(mongodb_credentials_block="mongodb-dev"),
    )

    with disable_run_logger():
        connection_url = config.mongo_config.get_connection_url()

    assert connection_url == expected_url


def test_get_connection_url_urlencodes_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys

    from pydantic import SecretStr

    username = "user+name"
    password = "p@ss:/?#"

    expected_url = (
        f"mongodb://{quote_plus(username)}:{quote_plus(password)}"
        "@host:27017/?appName=test"
    )

    mock_model = MagicMock()
    mock_model.protocol = "mongodb"
    mock_model.db_username = username
    mock_model.db_password = SecretStr(password)
    mock_model.host = "host:27017"
    mock_model.app_name = "test"

    mock_models_module = MagicMock()
    mock_models_module.MongoDbCredentials = MagicMock(
        load=MagicMock(return_value=mock_model),
    )
    monkeypatch.setitem(sys.modules, "models", mock_models_module)

    config = _make_config(
        monkeypatch=monkeypatch,
        mongo_config=MongoSourceConfig(mongodb_credentials_block="mongodb-dev"),
    )

    with disable_run_logger():
        connection_url = config.mongo_config.get_connection_url()

    assert connection_url == expected_url


def test_get_connection_url_block_load_failure_raises_value_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys

    # Create a mock models module to prevent importing the real models.py
    mock_models_module = MagicMock()
    mock_models_module.MongoDbCredentials = MagicMock(
        load=MagicMock(side_effect=ValueError("block not found")),
    )
    monkeypatch.setitem(sys.modules, "models", mock_models_module)

    config = _make_config(
        monkeypatch=monkeypatch,
        mongo_config=MongoSourceConfig(mongodb_credentials_block="mongodb-dev"),
    )

    with disable_run_logger(), pytest.raises(ValueError, match="mongodb-dev"):
        config.mongo_config.get_connection_url()
