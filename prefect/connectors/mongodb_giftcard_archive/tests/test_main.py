"""Unit tests for MongoDB Gift Card Archive main flow orchestration."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, call

import pytest

from prefect.exceptions import PrefectException
from prefect.logging import disable_run_logger

from .conftest import load_connector_module

MOCK_PIPELINES_DIR = "/mock-dlt-pipelines"
main_module = load_connector_module(
    "mongodb_giftcard_archive_main",
    "main.py",
    prerequisite_modules=(
        ("config", "config.py"),
        ("utils", "utils.py"),
        ("mongodb_giftcard_archive_config", "config.py"),
        ("mongodb_giftcard_archive_utils", "utils.py"),
    ),
)

pytestmark = pytest.mark.unit


def _make_collection(  # noqa: PLR0913
    collection_name: str = "Card",
    *,
    write_disposition: str = "replace",
    filter_: dict | None = None,
    projection: dict | None = None,
    limit: int | None = None,
    max_table_nesting: int = 0,
) -> SimpleNamespace:
    return SimpleNamespace(
        collection_name=collection_name,
        write_disposition=write_disposition,
        filter_=filter_,
        projection=projection,
        limit=limit,
        max_table_nesting=max_table_nesting,
    )


def _make_config(
    *,
    collections: list[SimpleNamespace] | None = None,
    refresh_mode: str | None = None,
    integration_test_mode: bool = False,
) -> SimpleNamespace:
    return SimpleNamespace(
        pipeline_name="mongodb_giftcard_archive",
        dataset_name="mongodb_giftcard_archive",
        env="DEV",
        dev_mode=True,
        refresh_mode=refresh_mode,
        integration_test_mode=integration_test_mode,
        mongo_config=SimpleNamespace(
            mongodb_credentials_block="mongodb-dev",
            database="CRM_CAS_GiftCardArchive",
            collections=collections or [_make_collection()],
            get_connection_url=MagicMock(return_value="mongodb://localhost:27017"),
        ),
        snowflake_config=SimpleNamespace(
            set_snowflake_credentials=MagicMock(),
        ),
        dlt_performance=SimpleNamespace(
            chunk_size=5000,
            parallel=False,
            data_item_format="dict",
        ),
    )


def _patch_process_collection_dependencies(
    monkeypatch: pytest.MonkeyPatch,
    config: SimpleNamespace,
    *,
    load_info: object | None = None,
) -> SimpleNamespace:
    """Patch all external calls in process_collection."""
    del config

    pipeline = MagicMock()
    source = object()
    expected_load_info = load_info if load_info is not None else {"status": "ok"}

    dlt_pipeline_mock = MagicMock(return_value=pipeline)
    get_pipelines_dir_mock = MagicMock(return_value=MOCK_PIPELINES_DIR)
    mongodb_collection_mock = MagicMock(return_value=source)
    load_mock = MagicMock(return_value=expected_load_info)
    cleanup_mock = MagicMock()

    monkeypatch.setattr(main_module.dlt, "pipeline", dlt_pipeline_mock)
    monkeypatch.setattr(main_module, "get_dlt_pipelines_dir", get_pipelines_dir_mock)
    monkeypatch.setattr(main_module, "mongodb_collection", mongodb_collection_mock)
    monkeypatch.setattr(main_module, "load_to_snowflake", load_mock)
    monkeypatch.setattr(main_module, "cleanup_pipeline", cleanup_mock)

    return SimpleNamespace(
        pipeline=pipeline,
        source=source,
        expected_load_info=expected_load_info,
        dlt_pipeline_mock=dlt_pipeline_mock,
        get_pipelines_dir_mock=get_pipelines_dir_mock,
        mongodb_collection_mock=mongodb_collection_mock,
        load_mock=load_mock,
        cleanup_mock=cleanup_mock,
    )


def test_process_collection_creates_per_collection_pipeline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    collection = _make_collection("Card")
    config = _make_config(collections=[collection])
    patched = _patch_process_collection_dependencies(monkeypatch, config)

    with disable_run_logger():
        main_module.process_collection.fn(config, collection)

    patched.dlt_pipeline_mock.assert_called_once_with(
        pipeline_name="mongodb_giftcard_archive_Card",
        destination="snowflake",
        dataset_name="mongodb_giftcard_archive",
        pipelines_dir=f"{MOCK_PIPELINES_DIR}/DEV",
        dev_mode=True,
        progress="log",
    )


def test_process_collection_syncs_destination(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    collection = _make_collection("Card")
    config = _make_config(collections=[collection])
    patched = _patch_process_collection_dependencies(monkeypatch, config)

    with disable_run_logger():
        main_module.process_collection.fn(config, collection)

    patched.pipeline.sync_destination.assert_called_once_with()


def test_process_collection_calls_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    collection = _make_collection("Card")
    config = _make_config(collections=[collection])
    patched = _patch_process_collection_dependencies(monkeypatch, config)

    with disable_run_logger():
        main_module.process_collection.fn(config, collection)

    patched.mongodb_collection_mock.assert_called_once_with(
        connection_url=config.mongo_config.get_connection_url(),
        database=config.mongo_config.database,
        collection=collection.collection_name,
        write_disposition=collection.write_disposition,
        chunk_size=config.dlt_performance.chunk_size,
        parallel=config.dlt_performance.parallel,
        data_item_format=config.dlt_performance.data_item_format,
        filter_=collection.filter_ or {},
        projection=collection.projection,
        limit=None,
        max_table_nesting=collection.max_table_nesting,
    )


def test_process_collection_calls_load_to_snowflake(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    collection = _make_collection("Card")
    config = _make_config(collections=[collection])
    patched = _patch_process_collection_dependencies(monkeypatch, config)

    with disable_run_logger():
        main_module.process_collection.fn(config, collection)

    patched.load_mock.assert_called_once_with(patched.pipeline, patched.source, config)


def test_process_collection_no_cleanup_in_normal_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    collection = _make_collection("Card")
    config = _make_config(collections=[collection], integration_test_mode=False)
    patched = _patch_process_collection_dependencies(monkeypatch, config)

    with disable_run_logger():
        main_module.process_collection.fn(config, collection)

    patched.cleanup_mock.assert_not_called()


def test_process_collection_cleanup_in_integration_test_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    collection = _make_collection("Card")
    config = _make_config(collections=[collection], integration_test_mode=True)
    patched = _patch_process_collection_dependencies(monkeypatch, config)

    with disable_run_logger():
        main_module.process_collection.fn(config, collection)

    patched.cleanup_mock.assert_called_once_with(patched.pipeline)


def test_process_collection_passes_refresh_mode() -> None:
    pipeline = MagicMock()
    source = object()
    config = _make_config(refresh_mode="drop_sources")

    with disable_run_logger():
        main_module.load_to_snowflake.fn(pipeline, source, config)

    pipeline.run.assert_called_once_with(
        data=source,
        refresh="drop_sources",
        loader_file_format="jsonl",
    )


def test_flow_sets_snowflake_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    collection = _make_collection("Card")
    config = _make_config(collections=[collection])
    monkeypatch.setattr(main_module, "process_collection", MagicMock())

    with disable_run_logger():
        main_module.copy_mongodb_giftcard_archive_to_snowflake.fn(config)

    config.snowflake_config.set_snowflake_credentials.assert_called_once_with()


def test_flow_calls_process_collection_for_each_collection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    collections = [_make_collection("Card"), _make_collection("CardDetail")]
    config = _make_config(collections=collections)
    process_mock = MagicMock()
    monkeypatch.setattr(main_module, "process_collection", process_mock)

    with disable_run_logger():
        main_module.copy_mongodb_giftcard_archive_to_snowflake.fn(config)

    assert process_mock.call_args_list == [
        call(config, collections[0]),
        call(config, collections[1]),
    ]


def test_flow_raises_prefect_exception_when_collection_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    collections = [_make_collection("Card")]
    config = _make_config(collections=collections)

    def _raise_for_collection(
        _config: SimpleNamespace,
        collection: SimpleNamespace,
    ) -> None:
        del collection
        raise RuntimeError

    monkeypatch.setattr(main_module, "process_collection", _raise_for_collection)

    with disable_run_logger(), pytest.raises(PrefectException, match="Card"):
        main_module.copy_mongodb_giftcard_archive_to_snowflake.fn(config)


def test_flow_continues_after_failed_collection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    collections = [_make_collection("Card"), _make_collection("CardDetail")]
    config = _make_config(collections=collections)
    process_mock = MagicMock(side_effect=[RuntimeError("boom"), {"status": "ok"}])
    monkeypatch.setattr(main_module, "process_collection", process_mock)

    with disable_run_logger(), pytest.raises(PrefectException):
        main_module.copy_mongodb_giftcard_archive_to_snowflake.fn(config)

    assert process_mock.call_args_list == [
        call(config, collections[0]),
        call(config, collections[1]),
    ]


def test_load_to_snowflake_uses_jsonl_format() -> None:
    config = _make_config(refresh_mode=None)
    pipeline = MagicMock()
    source = object()

    with disable_run_logger():
        result = main_module.load_to_snowflake.fn(pipeline, source, config)

    assert result == pipeline.run.return_value
    pipeline.run.assert_called_once_with(
        data=source,
        loader_file_format="jsonl",
    )


def test_load_to_snowflake_passes_refresh_mode_when_set() -> None:
    config = _make_config(refresh_mode="drop_sources")
    pipeline = MagicMock()
    source = object()

    with disable_run_logger():
        result = main_module.load_to_snowflake.fn(pipeline, source, config)

    assert result == pipeline.run.return_value
    pipeline.run.assert_called_once_with(
        data=source,
        refresh="drop_sources",
        loader_file_format="jsonl",
    )


def test_load_to_snowflake_no_refresh_when_none() -> None:
    config = _make_config(refresh_mode=None)
    pipeline = MagicMock()
    source = object()

    with disable_run_logger():
        main_module.load_to_snowflake.fn(pipeline, source, config)

    run_kwargs = pipeline.run.call_args.kwargs
    assert run_kwargs["data"] is source
    assert run_kwargs["loader_file_format"] == "jsonl"
    assert "refresh" not in run_kwargs


def test_load_to_snowflake_uses_is_not_none_for_refresh() -> None:
    """Ensure refresh is passed even for falsey non-None values."""
    config = _make_config(refresh_mode="drop_resources")
    pipeline = MagicMock()
    source = object()

    with disable_run_logger():
        main_module.load_to_snowflake.fn(pipeline, source, config)

    pipeline.run.assert_called_once_with(
        data=source,
        refresh="drop_resources",
        loader_file_format="jsonl",
    )
