"""Unit tests for SAP Emarsys main flow orchestration."""

from __future__ import annotations

import logging
from types import SimpleNamespace
from unittest.mock import MagicMock, call

import pytest

from prefect.exceptions import PrefectException
from prefect.logging import disable_run_logger

from .conftest import load_connector_module

MOCK_PIPELINES_DIR = "/mock-dlt-pipelines"
main_module = load_connector_module(
    "sap_emarsys_main",
    "main.py",
    prerequisite_modules=(
        ("config", "config.py"),
        ("utils", "utils.py"),
        ("source", "source.py"),
        ("state", "state.py"),
    ),
)

pytestmark = pytest.mark.unit


def _make_table(
    table_name: str = "client_snapshots",
    *,
    end_date: object | None = None,
    cursor_field: str | None = "partitiontime",
) -> SimpleNamespace:
    table = SimpleNamespace(
        table_name=table_name,
        end_date=end_date,
        cursor_field=cursor_field,
    )
    table.build_export_query = MagicMock(return_value="EXPORT SQL")
    return table


def _make_config(
    *,
    tables: list[SimpleNamespace] | None = None,
    refresh_mode: str | None = None,
    integration_test_mode: bool = False,
    split_incremental_loading: bool = False,
) -> SimpleNamespace:
    configured_tables = tables or [_make_table()]
    return SimpleNamespace(
        pipeline_name="sap_emarsys",
        dataset_name="sap_emarsys",
        env="DEV",
        dev_mode=True,
        refresh_mode=refresh_mode,
        integration_test_mode=integration_test_mode,
        split_incremental_loading=split_incremental_loading,
        bigquery_config=SimpleNamespace(
            project_id="sap-od-emadglprodde",
            bigquery_source_block="sap-emarsys-dev",
            gcs_export_bucket="client_bucket_sap-od-emadglprodde",
            bigquery_location="EU",
            schema_contract="evolve",
            tables=configured_tables,
            get_client=MagicMock(),
            get_credentials=MagicMock(),
        ),
        snowflake_config=SimpleNamespace(
            set_snowflake_credentials=MagicMock(),
        ),
    )


def _patch_process_table_dependencies(
    monkeypatch: pytest.MonkeyPatch,
    config: SimpleNamespace,
    *,
    run_id: str = "20260505_004500",
    cursor_value: str = "2026-05-01 00:00:00",
    load_info: object | None = None,
) -> SimpleNamespace:
    pipeline = MagicMock()
    source = object()
    expected_load_info = load_info if load_info is not None else {"status": "ok"}
    credentials_payload = {"type": "service_account"}

    dlt_pipeline_mock = MagicMock(return_value=pipeline)
    get_pipelines_dir_mock = MagicMock(return_value=MOCK_PIPELINES_DIR)
    get_cursor_mock = MagicMock(return_value=cursor_value)
    export_mock = MagicMock(return_value=run_id)
    load_mock = MagicMock(return_value=expected_load_info)
    source_mock = MagicMock(return_value=source)
    cleanup_mock = MagicMock()
    bq_client = MagicMock(name="bigquery-client")

    get_client_mock = MagicMock(return_value=bq_client)
    get_credentials_mock = MagicMock(return_value=credentials_payload)

    config.bigquery_config.get_client = get_client_mock
    config.bigquery_config.get_credentials = get_credentials_mock

    monkeypatch.setattr(main_module.dlt, "pipeline", dlt_pipeline_mock)
    monkeypatch.setattr(main_module, "get_dlt_pipelines_dir", get_pipelines_dir_mock)
    monkeypatch.setattr(main_module, "get_cursor_value_for_export", get_cursor_mock)
    monkeypatch.setattr(main_module, "export_table_to_gcs", export_mock)
    monkeypatch.setattr(main_module, "gcs_parquet_source", source_mock)
    monkeypatch.setattr(main_module, "load_to_snowflake", load_mock)
    monkeypatch.setattr(main_module, "cleanup_pipeline", cleanup_mock)

    return SimpleNamespace(
        pipeline=pipeline,
        source=source,
        expected_load_info=expected_load_info,
        dlt_pipeline_mock=dlt_pipeline_mock,
        get_pipelines_dir_mock=get_pipelines_dir_mock,
        get_cursor_mock=get_cursor_mock,
        export_mock=export_mock,
        load_mock=load_mock,
        source_mock=source_mock,
        cleanup_mock=cleanup_mock,
        bq_client=bq_client,
        get_client_mock=get_client_mock,
        get_credentials_mock=get_credentials_mock,
        credentials_payload=credentials_payload,
    )


def test_process_table_creates_per_table_pipeline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table = _make_table("client_snapshots")
    config = _make_config(tables=[table])
    patched = _patch_process_table_dependencies(monkeypatch, config)

    with disable_run_logger():
        main_module.process_table.fn(config, table)

    patched.dlt_pipeline_mock.assert_called_once_with(
        pipeline_name="sap_emarsys_client_snapshots",
        destination="snowflake",
        dataset_name="sap_emarsys",
        pipelines_dir=f"{MOCK_PIPELINES_DIR}/DEV",
        dev_mode=True,
        progress="log",
    )


def test_process_table_syncs_destination(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table = _make_table("client_snapshots")
    config = _make_config(tables=[table])
    patched = _patch_process_table_dependencies(monkeypatch, config)

    with disable_run_logger():
        main_module.process_table.fn(config, table)

    patched.pipeline.sync_destination.assert_called_once_with()


def test_process_table_stores_cursor_after_load(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table = _make_table("client_snapshots")
    config = _make_config(tables=[table])
    patched = _patch_process_table_dependencies(monkeypatch, config)

    with disable_run_logger():
        main_module.process_table.fn(config, table)

    patched.pipeline.sql_client.assert_not_called()
    patched.pipeline.managed_state.assert_not_called()


def test_process_table_passes_run_id_to_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table = _make_table("client_snapshots")
    config = _make_config(tables=[table])
    patched = _patch_process_table_dependencies(
        monkeypatch,
        config,
        run_id="run-42",
        cursor_value="2026-05-01 00:00:00",
    )

    with disable_run_logger():
        main_module.process_table.fn(config, table)

    patched.get_client_mock.assert_called_once_with()
    patched.get_credentials_mock.assert_called_once_with()
    patched.export_mock.assert_called_once_with(
        config,
        table,
        "2026-05-01 00:00:00",
        patched.bq_client,
    )
    patched.source_mock.assert_called_once_with(
        config,
        table,
        "run-42",
        patched.credentials_payload,
    )


def test_process_table_passes_refresh_mode_to_cursor_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table = _make_table("client_snapshots")
    config = _make_config(tables=[table], refresh_mode="drop_sources")
    patched = _patch_process_table_dependencies(
        monkeypatch,
        config,
        cursor_value="2026-05-01 00:00:00",
    )

    with disable_run_logger():
        main_module.process_table.fn(config, table)

    patched.get_cursor_mock.assert_called_once_with(
        patched.pipeline,
        table,
        refresh_mode="drop_sources",
    )
    patched.export_mock.assert_called_once_with(
        config,
        table,
        "2026-05-01 00:00:00",
        patched.bq_client,
    )


def test_process_table_raises_on_missing_service_account_info(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table = _make_table("client_snapshots")
    config = _make_config(tables=[table])
    patched = _patch_process_table_dependencies(monkeypatch, config)
    patched.get_credentials_mock.side_effect = ValueError("service_account_info")

    with (
        disable_run_logger(),
        pytest.raises(
            ValueError,
            match="service_account_info",
        ),
    ):
        main_module.process_table.fn(config, table)


def test_load_to_snowflake_uses_parquet_format() -> None:
    config = _make_config(refresh_mode=None)
    pipeline = MagicMock()
    source = object()

    with disable_run_logger():
        result = main_module.load_to_snowflake.fn(pipeline, source, config)

    assert result == pipeline.run.return_value
    pipeline.run.assert_called_once_with(
        data=source,
        schema_contract="evolve",
        loader_file_format="parquet",
    )


def test_flow_handles_failed_exports(monkeypatch: pytest.MonkeyPatch) -> None:
    tables = [
        SimpleNamespace(table_name="table_a"),
        SimpleNamespace(table_name="table_b"),
    ]
    config = _make_config(tables=tables)

    process_mock = MagicMock(side_effect=[RuntimeError("boom"), {"status": "ok"}])
    monkeypatch.setattr(main_module, "process_table", process_mock)

    with disable_run_logger(), pytest.raises(PrefectException):
        main_module.copy_sap_emarsys_to_snowflake.fn(config)

    config.snowflake_config.set_snowflake_credentials.assert_called_once_with()
    assert process_mock.call_args_list == [
        call(config, tables[0]),
        call(config, tables[1]),
    ]


def test_flow_raises_on_failures(monkeypatch: pytest.MonkeyPatch) -> None:
    tables = [SimpleNamespace(table_name="table_a")]
    config = _make_config(tables=tables)

    process_mock = MagicMock(side_effect=RuntimeError("export failed"))
    monkeypatch.setattr(main_module, "process_table", process_mock)

    with disable_run_logger(), pytest.raises(PrefectException, match="table_a"):
        main_module.copy_sap_emarsys_to_snowflake.fn(config)


def test_flow_logs_summary(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    logger_name = "test.bigquery_emarsys.flow"
    caplog.set_level(logging.INFO, logger=logger_name)

    tables = [
        SimpleNamespace(table_name="table_a"),
        SimpleNamespace(table_name="table_b"),
    ]
    config = _make_config(tables=tables)

    process_mock = MagicMock(side_effect=[{"status": "ok"}, RuntimeError("boom")])
    monkeypatch.setattr(main_module, "process_table", process_mock)
    monkeypatch.setattr(
        main_module,
        "get_run_logger",
        lambda: logging.getLogger(logger_name),
    )

    with pytest.raises(PrefectException):
        main_module.copy_sap_emarsys_to_snowflake.fn(config)

    assert any("Flow summary" in message for message in caplog.messages)


def test_load_to_snowflake_no_split_loading_runs_once() -> None:
    """When split loading is disabled, pipeline.run() is called exactly once."""
    config = _make_config(refresh_mode=None, split_incremental_loading=False)
    pipeline = MagicMock()
    source = object()

    with disable_run_logger():
        result = main_module.load_to_snowflake.fn(pipeline, source, config)

    assert result == pipeline.run.return_value
    pipeline.run.assert_called_once_with(
        data=source,
        schema_contract="evolve",
        loader_file_format="parquet",
    )


def test_load_to_snowflake_split_loading_loops_until_empty() -> None:
    """Split loading loops pipeline.run() until is_empty=True."""
    pipeline = MagicMock()
    source = object()
    pipeline.run.side_effect = [
        SimpleNamespace(is_empty=False),
        SimpleNamespace(is_empty=False),
        SimpleNamespace(is_empty=True),
    ]
    config = _make_config(split_incremental_loading=True)

    with disable_run_logger():
        result = main_module.load_to_snowflake.fn(pipeline, source, config)

    assert result.is_empty is True
    assert pipeline.run.call_count == 3
    for call_kwargs in pipeline.run.call_args_list:
        assert call_kwargs.kwargs["data"] is source
        assert call_kwargs.kwargs["schema_contract"] == "evolve"
        assert call_kwargs.kwargs["loader_file_format"] == "parquet"


def test_load_to_snowflake_split_loading_applies_refresh_only_on_first_iteration() -> (
    None
):
    """refresh_mode is only included in the first pipeline.run() kwargs."""
    pipeline = MagicMock()
    source = object()
    pipeline.run.side_effect = [
        SimpleNamespace(is_empty=False),
        SimpleNamespace(is_empty=True),
    ]
    config = _make_config(
        split_incremental_loading=True,
        refresh_mode="drop_data",
    )

    with disable_run_logger():
        main_module.load_to_snowflake.fn(pipeline, source, config)

    assert pipeline.run.call_count == 2
    first_call_kwargs = pipeline.run.call_args_list[0].kwargs
    second_call_kwargs = pipeline.run.call_args_list[1].kwargs
    assert first_call_kwargs.get("refresh") == "drop_data"
    assert second_call_kwargs.get("refresh") is None


def test_load_to_snowflake_split_loading_stops_immediately_when_empty() -> None:
    """When the first run returns is_empty=True, the loop does not iterate again."""
    pipeline = MagicMock()
    source = object()
    pipeline.run.return_value = SimpleNamespace(is_empty=True)
    config = _make_config(split_incremental_loading=True)

    with disable_run_logger():
        result = main_module.load_to_snowflake.fn(pipeline, source, config)

    pipeline.run.assert_called_once()
    assert result.is_empty is True
