"""Unit tests for SAP Emarsys parquet source configuration."""

from __future__ import annotations

import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

import pyarrow as pa
import pytest

from prefect.logging import disable_run_logger

from .conftest import load_connector_module

source_module = load_connector_module(
    "sap_emarsys_source",
    "source.py",
    prerequisite_modules=(
        ("config", "config.py"),
        ("utils", "utils.py"),
    ),
)
gcs_parquet_source = source_module.gcs_parquet_source

pytestmark = pytest.mark.unit


class FakeResource:
    """Capture dlt resource operations for source unit tests."""

    def __init__(
        self,
        *,
        bucket_url: str,
        file_glob: str,
        credentials: object,
        files_per_page: int = 100,
    ) -> None:
        """Initialize a fake resource with captured filesystem parameters."""
        self.bucket_url = bucket_url
        self.file_glob = file_glob
        self.credentials = credentials
        self.files_per_page = files_per_page
        self.pipe_target: object | None = None
        self.with_name_calls: list[str] = []
        self.apply_hints_calls: list[dict[str, object]] = []
        self.add_map_calls: list[object] = []
        self.add_limit_calls: list[dict[str, int]] = []

    def __or__(self, other: object) -> FakeResource:
        """Capture pipe target from filesystem resource chaining."""
        self.pipe_target = other
        return self

    def with_name(self, name: str) -> FakeResource:
        """Capture resource rename operations."""
        self.with_name_calls.append(name)
        return self

    def apply_hints(self, **kwargs: object) -> FakeResource:
        """Capture apply_hints calls made by the source function."""
        self.apply_hints_calls.append(kwargs)
        return self

    def add_map(self, mapper: object) -> FakeResource:
        """Capture add_map calls used for synthetic hash merge keys."""
        self.add_map_calls.append(mapper)
        return self

    def add_limit(
        self,
        *,
        max_items: int | None = None,
        max_time: float | None = None,
    ) -> FakeResource:
        """Capture add_limit calls used for integration-test file guardrails."""
        self.add_limit_calls.append({"max_items": max_items, "max_time": max_time})
        return self


def _make_config(
    *,
    bucket: str = "client_bucket",
    chunksize: int = 1000,
    env: str = "DEV",
    integration_test_mode: bool = False,
    split_incremental_loading: bool = False,
) -> object:
    return SimpleNamespace(
        bigquery_config=SimpleNamespace(gcs_export_bucket=bucket),
        dlt_performance=SimpleNamespace(read_parquet_kwargs={"chunksize": chunksize}),
        env=env,
        integration_test_mode=integration_test_mode,
        split_incremental_loading=split_incremental_loading,
    )


def _make_table(
    *,
    write_disposition: str = "append",
    primary_key: str | list[str] | None = None,
    cursor_field: str | None = None,
    files_per_page: int = 100,
    split_loading_max_items: int = 10,
) -> object:
    return SimpleNamespace(
        table_name="client_snapshots",
        table_name_with_emarsys_tenant_id="client_snapshots_790603410",
        file_glob="*.snappy.parquet",
        write_disposition=write_disposition,
        primary_key=primary_key,
        cursor_field=cursor_field,
        integration_test_file_limit=10,
        files_per_page=files_per_page,
        split_loading_max_items=split_loading_max_items,
    )


def _make_export_table(table_name: str = "client_snapshots") -> SimpleNamespace:
    table = SimpleNamespace(table_name=table_name)
    table.build_export_query = MagicMock(return_value="EXPORT SQL")
    return table


def _make_export_config() -> SimpleNamespace:
    return SimpleNamespace(
        bigquery_config=SimpleNamespace(
            project_id="sap-od-emadglprodde",
            bigquery_source_block="sap-emarsys-dev",
            gcs_export_bucket="client_bucket_sap-od-emadglprodde",
            bigquery_location="EU",
            schema_contract="evolve",
        ),
        env="DEV",
    )


def _patch_source_dependencies(
    monkeypatch: pytest.MonkeyPatch,
    *,
    parquet_return: object | None = None,
) -> tuple[dict[str, FakeResource], MagicMock, MagicMock]:
    captured: dict[str, FakeResource] = {}

    def fake_filesystem(
        *,
        bucket_url: str,
        file_glob: str,
        credentials: object,
        files_per_page: int = 100,
    ) -> FakeResource:
        resource = FakeResource(
            bucket_url=bucket_url,
            file_glob=file_glob,
            credentials=credentials,
            files_per_page=files_per_page,
        )
        captured["resource"] = resource
        return resource

    read_parquet_mock = MagicMock(return_value=parquet_return or object())
    incremental_mock = MagicMock(return_value="incremental-safety-net")

    monkeypatch.setattr(source_module, "filesystem", fake_filesystem)
    monkeypatch.setattr(source_module, "read_parquet", read_parquet_mock)
    monkeypatch.setattr(source_module.dlt.sources, "incremental", incremental_mock)

    return captured, read_parquet_mock, incremental_mock


def _patch_export_dependencies(
    monkeypatch: pytest.MonkeyPatch,
    *,
    run_id: str = "20260505_004500",
) -> tuple[SimpleNamespace, SimpleNamespace, MagicMock, MagicMock, MagicMock]:
    config = _make_export_config()
    table = _make_export_table()

    query_job = MagicMock(job_id="job-123")
    bq_client = MagicMock()
    bq_client.query.return_value = query_job

    build_run_id_mock = MagicMock(return_value=run_id)
    monkeypatch.setattr(source_module, "build_run_id", build_run_id_mock)

    return config, table, bq_client, query_job, build_run_id_mock


def test_gcs_parquet_source_creates_filesystem_resource(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _make_config(bucket="client_bucket_sap-od-emadglprodde")
    table = _make_table(write_disposition="append")
    credentials = {"project": "test-project"}
    run_id = "20260505_004500"

    captured, _, incremental_mock = _patch_source_dependencies(monkeypatch)

    with disable_run_logger():
        result = gcs_parquet_source.__wrapped__(config, table, run_id, credentials)

    resource = captured["resource"]
    assert resource.bucket_url == (
        "gs://client_bucket_sap-od-emadglprodde/"
        "client_snapshots_790603410/DEV/20260505_004500"
    )
    assert resource.file_glob == "*.snappy.parquet"
    assert resource.credentials == credentials
    assert resource.with_name_calls == ["client_snapshots"]
    assert resource is result
    assert resource.apply_hints_calls[0] == {
        "incremental": "incremental-safety-net",
    }
    incremental_mock.assert_called_once_with("modification_date", row_order="asc")


def test_gcs_parquet_source_uses_run_id_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _make_config(bucket="client_bucket")
    table = _make_table(write_disposition="append")
    run_id = "20261231_235959"

    captured, _, _ = _patch_source_dependencies(monkeypatch)

    with disable_run_logger():
        gcs_parquet_source.__wrapped__(config, table, run_id, {"creds": "value"})

    assert captured["resource"].bucket_url.endswith(f"/{run_id}")
    assert "/client_snapshots_790603410/DEV/" in captured["resource"].bucket_url


def test_gcs_parquet_source_applies_merge_hints_with_hash(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _make_config()
    table = _make_table(write_disposition="merge", primary_key=None)
    hash_mock = MagicMock(return_value="hash-value")

    captured, _, _ = _patch_source_dependencies(monkeypatch)
    monkeypatch.setattr(source_module, "compute_row_hash", hash_mock)

    with disable_run_logger():
        gcs_parquet_source.__wrapped__(config, table, "20260505_004500", None)

    resource = captured["resource"]
    assert len(resource.add_map_calls) == 1
    mapper = resource.add_map_calls[0]
    row = {"id": 10, "name": "alpha"}
    mapped_row = mapper(row)

    assert mapped_row == {"id": 10, "name": "alpha", "_row_hash": "hash-value"}
    hash_mock.assert_called_once_with(row)
    assert {
        "write_disposition": "merge",
        "primary_key": "_row_hash",
    } in resource.apply_hints_calls


def test_gcs_parquet_source_merge_mode_mapper_handles_record_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _make_config()
    table = _make_table(write_disposition="merge", primary_key=None)

    captured, _, _ = _patch_source_dependencies(monkeypatch)
    input_batch = pa.record_batch(
        [
            pa.array([1], type=pa.int64()),
            pa.array(["alpha"], type=pa.string()),
        ],
        names=["id", "name"],
    )
    expected_result = input_batch.append_column(
        "_row_hash",
        pa.array(["delegated-hash"], type=pa.string()),
    )
    append_mock = MagicMock(return_value=expected_result)
    monkeypatch.setattr(
        source_module,
        "append_row_hash_to_record_batch",
        append_mock,
        raising=False,
    )

    with disable_run_logger():
        gcs_parquet_source.__wrapped__(config, table, "20260505_004500", None)

    mapper = captured["resource"].add_map_calls[0]
    result = mapper(input_batch)

    assert isinstance(result, pa.RecordBatch)
    assert "_row_hash" in result.schema.names
    assert result == expected_result
    append_mock.assert_called_once_with(input_batch)


def test_gcs_parquet_source_merge_mode_mapper_handles_dict_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _make_config()
    table = _make_table(write_disposition="merge", primary_key=None)

    captured, _, _ = _patch_source_dependencies(monkeypatch)

    with disable_run_logger():
        gcs_parquet_source.__wrapped__(config, table, "20260505_004500", None)

    mapper = captured["resource"].add_map_calls[0]
    row = {"id": 1, "name": "alpha"}
    result = mapper(row)

    assert isinstance(result, dict)
    assert result["id"] == 1
    assert result["name"] == "alpha"
    assert isinstance(result["_row_hash"], str)
    assert len(result["_row_hash"]) == 64


def test_gcs_parquet_source_append_mode_no_hash(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _make_config()
    table = _make_table(write_disposition="append")
    hash_mock = MagicMock(return_value="should-not-be-used")

    captured, _, _ = _patch_source_dependencies(monkeypatch)
    monkeypatch.setattr(source_module, "compute_row_hash", hash_mock)

    with disable_run_logger():
        gcs_parquet_source.__wrapped__(config, table, "20260505_004500", None)

    resource = captured["resource"]
    assert resource.add_map_calls == []
    hash_mock.assert_not_called()
    assert {"write_disposition": "append"} in resource.apply_hints_calls


def test_gcs_parquet_source_replace_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _make_config()
    table = _make_table(write_disposition="replace")

    captured, _, _ = _patch_source_dependencies(monkeypatch)

    with disable_run_logger():
        gcs_parquet_source.__wrapped__(config, table, "20260505_004500", None)

    resource = captured["resource"]
    assert resource.add_map_calls == []
    assert {"write_disposition": "replace"} in resource.apply_hints_calls


def test_gcs_parquet_source_uses_configurable_chunksize(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _make_config(chunksize=4321)
    table = _make_table(write_disposition="append")

    captured, read_parquet_mock, _ = _patch_source_dependencies(monkeypatch)

    with disable_run_logger():
        gcs_parquet_source.__wrapped__(config, table, "20260505_004500", None)

    read_parquet_mock.assert_called_once_with(chunksize=4321)
    assert captured["resource"].pipe_target is read_parquet_mock.return_value


def test_gcs_parquet_source_applies_fixed_file_limit_in_integration_test_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _make_config(integration_test_mode=True)
    table = _make_table(write_disposition="append")

    captured, _, _ = _patch_source_dependencies(monkeypatch)

    with disable_run_logger():
        gcs_parquet_source.__wrapped__(config, table, "20260505_004500", None)

    assert len(captured["resource"].add_limit_calls) == 1
    assert captured["resource"].add_limit_calls[0] == {
        "max_items": table.integration_test_file_limit,
        "max_time": None,
    }


def test_gcs_parquet_source_does_not_apply_file_limit_in_normal_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _make_config(integration_test_mode=False)
    table = _make_table(write_disposition="append")

    captured, _, _ = _patch_source_dependencies(monkeypatch)

    with disable_run_logger():
        gcs_parquet_source.__wrapped__(config, table, "20260505_004500", None)

    assert captured["resource"].add_limit_calls == []


def test_gcs_parquet_source_persists_last_export_cursor_in_resource_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = _make_config(integration_test_mode=False)
    table = _make_table(write_disposition="append", cursor_field="partitiontime")
    table.format_cursor_value = lambda x: str(x)

    captured, _, _ = _patch_source_dependencies(monkeypatch)
    resource_state: dict[str, str] = {}
    monkeypatch.setattr(
        source_module.dlt.current,
        "resource_state",
        lambda: resource_state,
    )

    with disable_run_logger():
        gcs_parquet_source.__wrapped__(config, table, "20260505_004500", None)

    cursor_mapper = captured["resource"].add_map_calls[0]

    first_row = {"partitiontime": "2026-05-05 00:00:00", "id": 1}
    second_row = {"partitiontime": "2026-05-06 00:00:00", "id": 2}
    oldest_row = {"partitiontime": "2026-05-04 00:00:00", "id": 0}

    assert cursor_mapper(first_row) == first_row
    assert resource_state["last_export_cursor"] == "2026-05-05 00:00:00"

    assert cursor_mapper(second_row) == second_row
    assert resource_state["last_export_cursor"] == "2026-05-06 00:00:00"

    assert cursor_mapper(oldest_row) == oldest_row
    assert resource_state["last_export_cursor"] == "2026-05-06 00:00:00"


def test_export_table_to_gcs_builds_correct_query(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config, table, bq_client, _, build_run_id_mock = _patch_export_dependencies(
        monkeypatch,
    )

    with disable_run_logger():
        run_id = source_module.export_table_to_gcs.fn(
            config,
            table,
            "2026-05-01 00:00:00",
            bq_client,
        )

    assert run_id == "20260505_004500"
    build_run_id_mock.assert_called_once_with()
    bq_client.query.assert_called_once_with("EXPORT SQL", location="EU")
    table.build_export_query.assert_called_once_with(
        bucket="client_bucket_sap-od-emadglprodde",
        run_id="20260505_004500",
        cursor_value="2026-05-01 00:00:00",
        env="DEV",
    )


def test_gcs_parquet_source_passes_table_files_per_page_to_filesystem(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """files_per_page from table config is forwarded to filesystem()."""
    config = _make_config()
    table = _make_table(write_disposition="append", files_per_page=25)

    captured, _, _ = _patch_source_dependencies(monkeypatch)

    with disable_run_logger():
        gcs_parquet_source.__wrapped__(config, table, "20260505_004500", None)

    assert captured["resource"].files_per_page == 25


def test_gcs_parquet_source_applies_split_loading_max_items_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Add_limit with max_items from table config is applied.

    add_limit(max_items=split_loading_max_items) is applied to the filesystem
    resource when split_incremental_loading is enabled.
    """
    config = _make_config(split_incremental_loading=True)
    table = _make_table(write_disposition="append", split_loading_max_items=5)

    captured, _, _ = _patch_source_dependencies(monkeypatch)

    with disable_run_logger():
        gcs_parquet_source.__wrapped__(config, table, "20260505_004500", None)

    assert len(captured["resource"].add_limit_calls) == 1
    assert captured["resource"].add_limit_calls[0] == {
        "max_items": 5,
        "max_time": None,
    }


def test_gcs_parquet_source_no_split_limit_when_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """add_limit is NOT called when split_incremental_loading is False."""
    config = _make_config(split_incremental_loading=False)
    table = _make_table(write_disposition="append")

    captured, _, _ = _patch_source_dependencies(monkeypatch)

    with disable_run_logger():
        gcs_parquet_source.__wrapped__(config, table, "20260505_004500", None)

    assert captured["resource"].add_limit_calls == []


def test_export_table_to_gcs_waits_for_completion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config, table, bq_client, query_job, _ = _patch_export_dependencies(monkeypatch)

    with disable_run_logger():
        source_module.export_table_to_gcs.fn(
            config,
            table,
            None,
            bq_client,
        )

    query_job.result.assert_called_once_with()


def test_export_table_to_gcs_logs_query_and_duration(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    logger_name = "test.bigquery_emarsys.source"
    caplog.set_level(logging.INFO, logger=logger_name)

    config, table, bq_client, _, _ = _patch_export_dependencies(monkeypatch)

    monkeypatch.setattr(
        source_module,
        "get_run_logger",
        lambda: logging.getLogger(logger_name),
    )
    monotonic_mock = MagicMock(side_effect=[10.0, 14.0])
    monkeypatch.setattr(source_module.time, "monotonic", monotonic_mock)

    source_module.export_table_to_gcs.fn(
        config,
        table,
        "2026-05-01 00:00:00",
        bq_client,
    )

    assert any("EXPORT SQL" in message for message in caplog.messages)
    assert any("job-123" in message for message in caplog.messages)
    assert any("4.00" in message for message in caplog.messages)
