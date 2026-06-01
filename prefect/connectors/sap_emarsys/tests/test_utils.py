"""Unit tests for BigQuery Emarsys utility helpers."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from types import MappingProxyType
from unittest.mock import MagicMock

import pyarrow as pa
import pytest

from prefect.logging import disable_run_logger

from .conftest import load_connector_module

utils_module = load_connector_module("sap_emarsys_utils", "utils.py")

cleanup_pipeline = utils_module.cleanup_pipeline
compute_row_hash = utils_module.compute_row_hash
is_missing_table_error = utils_module._is_missing_table_error

pytestmark = pytest.mark.unit


def test_cleanup_pipeline() -> None:
    pipeline = MagicMock()
    client_context = pipeline.sql_client.return_value
    client = client_context.__enter__.return_value
    client.database_name = "TEST_DB"
    client.dataset_name = "TEST_SCHEMA"

    query_context = client.execute_query.return_value
    query_context.__enter__.return_value.fetchone.return_value = (
        "Schema TEST_DB.TEST_SCHEMA successfully dropped.",
    )

    with disable_run_logger():
        cleanup_pipeline(pipeline)

    pipeline.sql_client.assert_called_once_with()
    client.execute_query.assert_called_once_with(
        "DROP SCHEMA IF EXISTS TEST_DB.TEST_SCHEMA",
    )


def test_compute_row_hash() -> None:
    record = {
        "id": 1,
        "name": "alpha",
        "updated_at": datetime(2026, 5, 5, 0, 45, tzinfo=UTC),
    }

    expected_payload = json.dumps(record, sort_keys=True, default=str)
    expected_hash = hashlib.sha256(expected_payload.encode("utf-8")).hexdigest()

    assert compute_row_hash(record) == expected_hash


def test_compute_row_hash_order_independent() -> None:
    first = {"a": 1, "b": "two", "c": 3.0}
    second = {"c": 3.0, "a": 1, "b": "two"}

    assert compute_row_hash(first) == compute_row_hash(second)


def test_compute_row_hash_excludes_dlt_columns() -> None:
    base = {"id": 10, "name": "beta"}
    with_dlt_metadata = {
        "id": 10,
        "name": "beta",
        "_dlt_id": "abc123",
        "_dlt_load_id": "load-9",
    }

    assert compute_row_hash(base) == compute_row_hash(with_dlt_metadata)


def test_build_run_id_formats_timestamp(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FixedDateTime:
        @classmethod
        def now(cls, tz: object) -> datetime:
            assert tz == UTC
            return datetime(2026, 5, 5, 0, 45, tzinfo=UTC)

    monkeypatch.setattr(utils_module, "datetime", _FixedDateTime)

    run_id = utils_module.build_run_id()

    assert run_id == "20260505_004500"


def test_append_row_hash_to_record_batch_matches_single_row_hashes() -> None:
    batch = pa.record_batch(
        {
            "id": pa.array([1, 2], type=pa.int64()),
            "name": pa.array(["alpha", "beta"], type=pa.string()),
            "updated_at": pa.array(
                [
                    "2026-05-05T00:45:00+00:00",
                    "2026-05-06T00:45:00+00:00",
                ],
                type=pa.string(),
            ),
        },
    )

    hashed_batch = utils_module.append_row_hash_to_record_batch(batch)
    hashed_rows = hashed_batch.to_pydict()["_row_hash"]
    expected_hashes = [compute_row_hash(row) for row in batch.to_pylist()]

    assert "_row_hash" in hashed_batch.schema.names
    assert hashed_rows == expected_hashes


def test_append_row_hash_to_record_batch_excludes_dlt_metadata() -> None:
    with_dlt_metadata = pa.record_batch(
        {
            "id": pa.array([1, 2], type=pa.int64()),
            "name": pa.array(["alpha", "beta"], type=pa.string()),
            "_dlt_id": pa.array(["id-1", "id-2"], type=pa.string()),
            "_dlt_load_id": pa.array(["load-a", "load-b"], type=pa.string()),
        },
    )
    without_dlt_metadata = pa.record_batch(
        {
            "id": pa.array([1, 2], type=pa.int64()),
            "name": pa.array(["alpha", "beta"], type=pa.string()),
        },
    )

    with_metadata_hashes = utils_module.append_row_hash_to_record_batch(
        with_dlt_metadata,
    ).to_pydict()["_row_hash"]
    without_metadata_hashes = utils_module.append_row_hash_to_record_batch(
        without_dlt_metadata,
    ).to_pydict()["_row_hash"]

    assert with_metadata_hashes == without_metadata_hashes


def test_append_row_hash_to_record_batch_preserves_existing_columns() -> None:
    batch = pa.record_batch(
        {
            "id": pa.array([3], type=pa.int64()),
            "name": pa.array(["gamma"], type=pa.string()),
            "status": pa.array(["active"], type=pa.string()),
        },
    )

    hashed_batch = utils_module.append_row_hash_to_record_batch(batch)

    assert set(batch.schema.names).issubset(set(hashed_batch.schema.names))
    assert "_row_hash" in hashed_batch.schema.names


def test_compute_row_hash_accepts_mapping_input() -> None:
    record = {"id": 12, "name": "delta", "updated_at": "2026-05-05"}
    mapping_record = MappingProxyType(record)

    assert compute_row_hash(mapping_record) == compute_row_hash(record)


@pytest.mark.parametrize(
    ("error_message", "expected_result"),
    [
        ("SQL compilation error: table does not exist", True),
        ("Object does not exist or not authorized.", True),
        ("permission denied", False),
    ],
)
def test_is_missing_table_error(error_message: str, expected_result: object) -> None:
    error = RuntimeError(error_message)

    assert is_missing_table_error(error) is expected_result
