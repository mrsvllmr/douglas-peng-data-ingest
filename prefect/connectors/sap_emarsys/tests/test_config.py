"""Unit tests for BigQuery Emarsys configuration models."""

from datetime import UTC, datetime
from typing import ClassVar

import pytest
from dlt.common.configuration.exceptions import ConfigFieldMissingException

from .conftest import load_connector_module

config_module = load_connector_module("sap_emarsys_config", "config.py")

BigQueryExportSource = config_module.BigQueryExportSource
BigQueryExportTable = config_module.BigQueryExportTable
BigqueryEmarsysConfig = config_module.BigqueryEmarsysConfig
DltPerformanceConfig = config_module.DltPerformanceConfig
SnowflakeDestination = config_module.SnowflakeDestination

pytestmark = pytest.mark.unit


class _DummyDlt:
    """Simple dlt stub to isolate global config side effects in tests."""

    def __init__(self, config: dict[str, object] | None = None) -> None:
        self.config: dict[str, object] = {} if config is None else config


class _DummyResolvedConfig:
    """Minimal object compatible with ConfigFieldMissingException metadata access."""

    __resolved_fields_set__: ClassVar[list[str]] = []


class _DummyDltConfigAccessor(dict[str, object]):
    """Mimic dlt config behavior where None access raises missing field errors."""

    def __getitem__(self, key: str) -> object:
        value = self.get(key)
        if value is None:
            raise ConfigFieldMissingException(
                config=_DummyResolvedConfig(),
                traces={key: []},
            )
        return value


class _DummyLogger:
    """Simple logger double that records warning/error calls."""

    def __init__(self) -> None:
        self.warning_calls: list[tuple[str, tuple[object, ...]]] = []
        self.error_calls: list[tuple[str, tuple[object, ...]]] = []

    def info(self, _: str, *args: object) -> None:
        del args

    def warning(self, message: str, *args: object) -> None:
        self.warning_calls.append((message, args))

    def error(self, message: str, *args: object) -> None:
        self.error_calls.append((message, args))


def test_bigquery_export_table_schema_generation() -> None:
    standard_table = BigQueryExportTable(
        table_name="client_snapshots",
        write_disposition="append",
        emarsys_tenant_id="790603410",
        project_id="sap-od-emadglprodde",
    )

    custom_table = BigQueryExportTable(
        table_name="automation_programs",
        write_disposition="replace",
        emarsys_tenant_id="790603410",
        project_id="sap-od-emadglprodde",
    )

    assert standard_table.dataset_schema == "emarsys_emadglprodde_790603410"
    assert (
        standard_table.table_name_with_emarsys_tenant_id == "client_snapshots_790603410"
    )
    assert custom_table.dataset_schema == "editable_dataset"
    assert custom_table.table_name_with_emarsys_tenant_id == "automation_programs"


def test_bigquery_export_table_full_table_name() -> None:
    table = BigQueryExportTable(
        table_name="client_snapshots",
        write_disposition="append",
        emarsys_tenant_id="790603410",
        project_id="sap-od-emadglprodde",
    )

    assert (
        table.fully_qualified_table_name == "sap-od-emadglprodde."
        "emarsys_emadglprodde_790603410.client_snapshots_790603410"
    )


def test_bigquery_export_source_post_init() -> None:
    source = BigQueryExportSource(
        project_id="sap-od-emadglprodde",
        tables=[
            BigQueryExportTable(
                table_name="client_snapshots",
                write_disposition="append",
            ),
            BigQueryExportTable(
                table_name="automation_programs",
                write_disposition="replace",
            ),
        ],
        bigquery_source_block="gcp-bigquery",
        schema_contract="evolve",
        gcs_export_bucket="client_bucket_sap-od-emadglprodde",
    )

    standard_table = source.tables[0]
    custom_table = source.tables[1]

    assert standard_table.project_id == "sap-od-emadglprodde"
    assert standard_table.emarsys_tenant_id == "790603410"
    assert standard_table.dataset_schema == "emarsys_emadglprodde_790603410"

    assert custom_table.project_id == "sap-od-emadglprodde"
    assert custom_table.emarsys_tenant_id == "790603410"
    assert custom_table.dataset_schema == "editable_dataset"


def test_bigquery_emarsys_config_model_post_init(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dummy_dlt = _DummyDlt()
    monkeypatch.setattr(config_module, "dlt", dummy_dlt)

    source = BigQueryExportSource(
        project_id="sap-od-emadglprodde",
        tables=[
            BigQueryExportTable(
                table_name="client_snapshots",
                write_disposition="append",
                cursor_field="partitiontime",
                initial_value=datetime(2026, 5, 1, tzinfo=UTC),
            ),
        ],
        bigquery_source_block="gcp-bigquery",
        schema_contract="evolve",
        gcs_export_bucket="client_bucket_sap-od-emadglprodde",
    )

    performance = DltPerformanceConfig(
        extract_workers=9,
        extract_max_parallel_items=50,
        normalize_workers=2,
        load_workers=30,
        buffer_max_items=777,
        file_max_items=123,
        file_max_bytes=456,
        parquet_chunksize=3000,
        use_vectorized_scanner=False,
    )

    BigqueryEmarsysConfig(
        env="DEV",
        bigquery_config=source,
        snowflake_config=SnowflakeDestination(
            snowflake_destination_block="snowflake-block",
        ),
        refresh_mode=None,
        log_level="DEBUG",
        delete_completed_jobs=False,
        dlt_performance=performance,
    )

    assert dummy_dlt.config["extract.workers"] == 9
    assert dummy_dlt.config["extract.max_parallel_items"] == 50
    assert dummy_dlt.config["normalize.workers"] == 2
    assert dummy_dlt.config["load.workers"] == 30
    assert dummy_dlt.config["data_writer.buffer_max_items"] == 777
    assert dummy_dlt.config["data_writer.file_max_items"] == 123
    assert dummy_dlt.config["data_writer.file_max_bytes"] == 456
    assert dummy_dlt.config["destination.snowflake.use_vectorized_scanner"] is False
    assert dummy_dlt.config["runtime.log_level"] == "DEBUG"
    assert dummy_dlt.config["normalize.parquet_normalizer.add_dlt_id"] is True
    assert dummy_dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] is True
    assert dummy_dlt.config["load.delete_completed_jobs"] is False


def test_bigquery_emarsys_config_accepts_drop_sources_refresh_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dummy_dlt = _DummyDlt()
    monkeypatch.setattr(config_module, "dlt", dummy_dlt)

    source = BigQueryExportSource(
        project_id="sap-od-emadglprodde",
        tables=[
            BigQueryExportTable(
                table_name="client_snapshots",
                write_disposition="append",
            ),
        ],
        bigquery_source_block="gcp-bigquery",
        schema_contract="evolve",
        gcs_export_bucket="client_bucket_sap-od-emadglprodde",
    )

    config = BigqueryEmarsysConfig(
        env="DEV",
        bigquery_config=source,
        snowflake_config=SnowflakeDestination(
            snowflake_destination_block="snowflake-block",
        ),
        refresh_mode="drop_sources",
    )

    assert config.refresh_mode == "drop_sources"


def test_build_export_uri() -> None:
    table = BigQueryExportTable(
        table_name="client_snapshots",
        write_disposition="append",
        emarsys_tenant_id="790603410",
        project_id="sap-od-emadglprodde",
    )

    export_uri = table.build_export_uri(
        bucket="client_bucket_sap-od-emadglprodde",
        run_id="20260505_004500",
        env="PROD",
    )

    assert (
        export_uri
        == "gs://client_bucket_sap-od-emadglprodde/client_snapshots_790603410/PROD/20260505_004500/*.snappy.parquet"
    )


def test_file_glob_uses_configured_extension() -> None:
    table = BigQueryExportTable(
        table_name="client_snapshots",
        write_disposition="append",
        file_extension=".snappy.parquet",
    )

    assert table.file_glob == "*.snappy.parquet"


def test_build_export_query_incremental() -> None:
    table = BigQueryExportTable(
        table_name="client_snapshots",
        write_disposition="append",
        cursor_field="partitiontime",
        emarsys_tenant_id="790603410",
        project_id="sap-od-emadglprodde",
    )

    query = table.build_export_query(
        bucket="client_bucket_sap-od-emadglprodde",
        run_id="20260505_004500",
        cursor_value="2026-05-05 00:00:00",
        env="PROD",
    )

    assert "EXPORT DATA OPTIONS" in query
    assert "overwrite=false" in query
    assert (
        "FROM `sap-od-emadglprodde."
        "emarsys_emadglprodde_790603410.client_snapshots_790603410`"
    ) in query
    assert "client_snapshots_790603410/PROD/20260505_004500/" in query
    assert "WHERE partitiontime >= '2026-05-05 00:00:00'" in query


def test_build_export_query_replace() -> None:
    table = BigQueryExportTable(
        table_name="automation_programs",
        write_disposition="replace",
        emarsys_tenant_id="790603410",
        project_id="sap-od-emadglprodde",
    )

    query = table.build_export_query(
        bucket="client_bucket_sap-od-emadglprodde",
        run_id="20260505_004500",
        cursor_value=None,
        env="PROD",
    )

    assert "EXPORT DATA OPTIONS" in query
    assert "overwrite=true" in query
    assert "FROM `sap-od-emadglprodde.editable_dataset.automation_programs`" in query
    assert "WHERE" not in query


def test_build_export_query_date_only_cursor() -> None:
    table = BigQueryExportTable(
        table_name="contact_list_mapping",
        write_disposition="append",
        cursor_field="contact_list_execution_date",
        cursor_value_format="date",
        emarsys_tenant_id="790603410",
        project_id="sap-od-emadglprodde",
    )

    query = table.build_export_query(
        bucket="client_bucket_sap-od-emadglprodde",
        run_id="20260505_004500",
        cursor_value=datetime(2026, 5, 5, 23, 15, tzinfo=UTC),
        env="PROD",
    )

    assert "WHERE contact_list_execution_date >= '2026-05-05'" in query
    assert "2026-05-05 23:15:00" not in query


def test_build_export_query_with_lower_and_exclusive_upper_bound() -> None:
    table = BigQueryExportTable(
        table_name="client_snapshots",
        write_disposition="append",
        cursor_field="partitiontime",
        end_value=datetime(2026, 5, 7, 0, 0, tzinfo=UTC),
        emarsys_tenant_id="790603410",
        project_id="sap-od-emadglprodde",
    )

    query = table.build_export_query(
        bucket="client_bucket_sap-od-emadglprodde",
        run_id="20260505_004500",
        cursor_value="2026-05-05 00:00:00",
        env="PROD",
    )

    assert (
        "WHERE partitiontime >= '2026-05-05 00:00:00' "
        "AND partitiontime < '2026-05-07 00:00:00'"
    ) in query
    assert "partitiontime <=" not in query


def test_build_export_query_with_upper_bound_only() -> None:
    table = BigQueryExportTable(
        table_name="contact_list_mapping",
        write_disposition="append",
        cursor_field="contact_list_execution_date",
        cursor_value_format="date",
        end_value=datetime(2026, 5, 7, 18, 30, tzinfo=UTC),
        emarsys_tenant_id="790603410",
        project_id="sap-od-emadglprodde",
    )

    query = table.build_export_query(
        bucket="client_bucket_sap-od-emadglprodde",
        run_id="20260505_004500",
        cursor_value=None,
        env="PROD",
    )

    assert "WHERE contact_list_execution_date < '2026-05-07'" in query
    assert "2026-05-07 18:30:00" not in query


def test_dlt_performance_config_defaults() -> None:
    performance = DltPerformanceConfig()

    assert performance.extract_workers == 5
    assert performance.extract_max_parallel_items == 20
    assert performance.normalize_workers == 1
    assert performance.load_workers == 20
    assert performance.buffer_max_items == 5000
    assert performance.file_max_items is None
    assert performance.file_max_bytes is None
    assert performance.parquet_chunksize == 1000
    assert performance.use_pyarrow is True
    assert performance.use_vectorized_scanner is True


def test_dlt_performance_config_read_parquet_kwargs() -> None:
    performance = DltPerformanceConfig(parquet_chunksize=3000, use_pyarrow=False)

    assert performance.read_parquet_kwargs == {
        "chunksize": 3000,
        "use_pyarrow": False,
    }


def test_removed_legacy_table_fields_are_ignored() -> None:
    table = BigQueryExportTable(
        table_name="contact_list_mapping",
        write_disposition="append",
        is_high_cardinality_cursor=True,
        use_time_window=True,
        time_window_size_days=3,
        table_backend="sqlalchemy",
    )

    dumped = table.model_dump()
    assert "is_high_cardinality_cursor" not in dumped
    assert "use_time_window" not in dumped
    assert "time_window_size_days" not in dumped
    assert "table_backend" not in dumped


def test_removed_legacy_config_fields_are_ignored(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dummy_dlt = _DummyDlt()
    monkeypatch.setattr(config_module, "dlt", dummy_dlt)

    source = BigQueryExportSource(
        project_id="sap-od-emadglprodde",
        tables=[
            BigQueryExportTable(
                table_name="contact_list_mapping",
                write_disposition="append",
                cursor_field="contact_list_execution_date",
                initial_value=datetime(2026, 5, 1, 0, 0, tzinfo=UTC),
            ),
        ],
        bigquery_source_block="gcp-bigquery",
        schema_contract="evolve",
    )

    config = BigqueryEmarsysConfig(
        env="DEV",
        bigquery_config=source,
        snowflake_config=SnowflakeDestination(
            snowflake_destination_block="snowflake-block",
        ),
        refresh_mode=None,
        sample_size=2,
        chunk_size=500,
        copy_files_to_local_dir=True,
    )

    dumped = config.model_dump()
    assert config.is_prod_env is False
    assert "sample_size" not in dumped
    assert "chunk_size" not in dumped
    assert "copy_files_to_local_dir" not in dumped


def test_non_prod_warning_happens_during_init_not_property_access(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dummy_dlt = _DummyDlt()
    logger = _DummyLogger()
    monkeypatch.setattr(config_module, "dlt", dummy_dlt)
    monkeypatch.setattr(config_module, "get_run_logger", lambda: logger)

    source = BigQueryExportSource(
        project_id="sap-od-emadglprodde",
        tables=[
            BigQueryExportTable(
                table_name="client_snapshots",
                write_disposition="append",
            ),
        ],
        bigquery_source_block="gcp-bigquery",
        schema_contract="evolve",
        gcs_export_bucket="client_bucket_sap-od-emadglprodde",
    )

    config = BigqueryEmarsysConfig(
        env="DEV",
        bigquery_config=source,
        snowflake_config=SnowflakeDestination(
            snowflake_destination_block="snowflake-block",
        ),
        refresh_mode=None,
    )

    assert len(logger.warning_calls) == 1
    assert config.is_prod_env is False
    assert len(logger.warning_calls) == 1


def test_set_snowflake_credentials_externalbrowser_sets_authenticator(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Credentials:
        account = "acc"
        user = "usr"
        role = "role"
        authenticator = "externalbrowser"

    class _Connector:
        credentials = _Credentials()
        database = "db"
        schema_ = "schema"
        warehouse = "warehouse"

    monkeypatch.setattr(config_module.os, "environ", {})
    monkeypatch.setattr(config_module, "get_run_logger", lambda: _DummyLogger())
    monkeypatch.setattr(
        config_module.SnowflakeConnector,
        "load",
        lambda _: _Connector(),
    )

    destination = SnowflakeDestination(snowflake_destination_block="snowflake-block")

    destination.set_snowflake_credentials()

    prefix = "DESTINATION__SNOWFLAKE__CREDENTIALS_"
    assert config_module.os.environ[f"{prefix}_AUTHENTICATOR"] == "externalbrowser"
    assert f"{prefix}_PRIVATE_KEY" not in config_module.os.environ
    assert f"{prefix}_PRIVATE_KEY_PASSPHRASE" not in config_module.os.environ


def test_set_snowflake_credentials_snowflake_auth_sets_private_key_and_passphrase(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Secret:
        def __init__(self, value: str | bytes) -> None:
            self._value = value

        def get_secret_value(self) -> str | bytes:
            return self._value

    class _Credentials:
        account = "acc"
        user = "usr"
        role = "role"
        authenticator = "snowflake"
        private_key_passphrase = _Secret("passphrase")
        private_key = _Secret(b"private-key")

    class _Connector:
        credentials = _Credentials()
        database = "db"
        schema_ = "schema"
        warehouse = "warehouse"

    monkeypatch.setattr(config_module.os, "environ", {})
    monkeypatch.setattr(config_module, "get_run_logger", lambda: _DummyLogger())
    monkeypatch.setattr(
        config_module.SnowflakeConnector,
        "load",
        lambda _: _Connector(),
    )

    destination = SnowflakeDestination(snowflake_destination_block="snowflake-block")

    destination.set_snowflake_credentials()

    prefix = "DESTINATION__SNOWFLAKE__CREDENTIALS_"
    assert config_module.os.environ[f"{prefix}_PRIVATE_KEY"] == "private-key"
    assert config_module.os.environ[f"{prefix}_PRIVATE_KEY_PASSPHRASE"] == "passphrase"


def test_snowflake_unknown_authenticator_raises_value_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Secret:
        def __init__(self, value: str | bytes) -> None:
            self._value = value

        def get_secret_value(self) -> str | bytes:
            return self._value

    class _Credentials:
        account = "acc"
        user = "usr"
        role = "role"
        authenticator = "jwt"
        private_key_passphrase = _Secret("ignored")
        private_key = _Secret(b"ignored")

    class _Connector:
        credentials = _Credentials()
        database = "db"
        schema_ = "schema"
        warehouse = "warehouse"

    logger = _DummyLogger()
    monkeypatch.setattr(config_module, "get_run_logger", lambda: logger)
    monkeypatch.setattr(
        config_module.SnowflakeConnector,
        "load",
        lambda _: _Connector(),
    )

    destination = SnowflakeDestination(snowflake_destination_block="snowflake-block")

    with pytest.raises(ValueError, match="Unsupported Snowflake authenticator"):
        destination.set_snowflake_credentials()

    assert len(logger.error_calls) == 1


def test_model_post_init_clears_optional_file_limits_on_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dummy_dlt = _DummyDlt()
    monkeypatch.setattr(config_module, "dlt", dummy_dlt)

    source = BigQueryExportSource(
        project_id="sap-od-emadglprodde",
        tables=[
            BigQueryExportTable(
                table_name="client_snapshots",
                write_disposition="append",
            ),
        ],
        bigquery_source_block="gcp-bigquery",
        schema_contract="evolve",
        gcs_export_bucket="client_bucket_sap-od-emadglprodde",
    )

    BigqueryEmarsysConfig(
        env="DEV",
        bigquery_config=source,
        snowflake_config=SnowflakeDestination(
            snowflake_destination_block="snowflake-block",
        ),
        refresh_mode=None,
        dlt_performance=DltPerformanceConfig(file_max_items=11, file_max_bytes=22),
    )

    assert dummy_dlt.config["data_writer.file_max_items"] == 11
    assert dummy_dlt.config["data_writer.file_max_bytes"] == 22

    BigqueryEmarsysConfig(
        env="DEV",
        bigquery_config=source,
        snowflake_config=SnowflakeDestination(
            snowflake_destination_block="snowflake-block",
        ),
        refresh_mode=None,
        dlt_performance=DltPerformanceConfig(file_max_items=None, file_max_bytes=None),
    )

    assert dummy_dlt.config.get("data_writer.file_max_items") is None
    assert dummy_dlt.config.get("data_writer.file_max_bytes") is None


def test_model_post_init_uses_real_dlt_accessor_for_optional_limits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dummy_dlt = _DummyDlt(config=_DummyDltConfigAccessor())
    monkeypatch.setattr(config_module, "dlt", dummy_dlt)

    source = BigQueryExportSource(
        project_id="sap-od-emadglprodde",
        tables=[
            BigQueryExportTable(
                table_name="client_snapshots",
                write_disposition="append",
            ),
        ],
        bigquery_source_block="gcp-bigquery",
        schema_contract="evolve",
        gcs_export_bucket="client_bucket_sap-od-emadglprodde",
    )

    BigqueryEmarsysConfig(
        env="DEV",
        bigquery_config=source,
        snowflake_config=SnowflakeDestination(
            snowflake_destination_block="snowflake-block",
        ),
        refresh_mode=None,
        dlt_performance=DltPerformanceConfig(file_max_items=11, file_max_bytes=22),
    )

    assert dummy_dlt.config.get("data_writer.file_max_items") == 11
    assert dummy_dlt.config.get("data_writer.file_max_bytes") == 22

    BigqueryEmarsysConfig(
        env="DEV",
        bigquery_config=source,
        snowflake_config=SnowflakeDestination(
            snowflake_destination_block="snowflake-block",
        ),
        refresh_mode=None,
        dlt_performance=DltPerformanceConfig(
            file_max_items=None,
            file_max_bytes=None,
        ),
    )

    assert dummy_dlt.config.get("data_writer.file_max_items") is None
    assert dummy_dlt.config.get("data_writer.file_max_bytes") is None
    with pytest.raises(ConfigFieldMissingException):
        _ = dummy_dlt.config["data_writer.file_max_items"]
    with pytest.raises(ConfigFieldMissingException):
        _ = dummy_dlt.config["data_writer.file_max_bytes"]


def test_build_export_query_merge_disposition_uses_non_overwrite() -> None:
    table = BigQueryExportTable(
        table_name="client_updates",
        write_disposition="merge",
        cursor_field="loaded_at",
        emarsys_tenant_id="790603410",
        project_id="sap-od-emadglprodde",
    )

    query = table.build_export_query(
        bucket="client_bucket_sap-od-emadglprodde",
        run_id="20260505_004500",
        cursor_value="2026-05-05 00:00:00",
        env="PROD",
    )

    assert "EXPORT DATA OPTIONS" in query
    assert "overwrite=false" in query
    assert "WHERE loaded_at >= '2026-05-05 00:00:00'" in query
