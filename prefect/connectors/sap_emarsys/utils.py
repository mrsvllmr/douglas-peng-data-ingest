"""Utility helpers for the BigQuery Emarsys connector."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pyarrow as pa

from prefect import get_run_logger

if TYPE_CHECKING:
    from collections.abc import Mapping

    import dlt


def build_run_id() -> str:
    """Build a timestamped run identifier for GCS export paths.

    Returns:
        Run identifier in YYYYMMDD_HHMMSS format using current UTC time.

    """
    return datetime.now(tz=UTC).strftime("%Y%m%d_%H%M%S")


def cleanup_pipeline(pipeline: dlt.Pipeline) -> None:
    """Drop the connector schema for cleanup scenarios.

    Args:
        pipeline: dlt pipeline whose dataset schema should be dropped.

    """
    logger = get_run_logger()

    with (
        pipeline.sql_client() as client,
        client.execute_query(
            f"DROP SCHEMA IF EXISTS {client.database_name}.{client.dataset_name}",
        ) as cursor,
    ):
        result = cursor.fetchone()
        if result:
            logger.info(
                "Integration test mode is enabled. Dropping schema %s.%s.",
                client.database_name,
                client.dataset_name,
            )
            logger.info("%s", result[0])


def compute_row_hash(record: Mapping[str, object]) -> str:
    """Compute a deterministic SHA-256 hash for a row payload.

    dlt metadata keys `_dlt_id` and `_dlt_load_id` are excluded from hashing
    to keep values stable across runs.

    Args:
        record: Row dictionary to hash.

    Returns:
        Hex digest of the normalized record payload.

    """
    excluded_columns = {"_dlt_id", "_dlt_load_id"}
    filtered_record = {
        key: value for key, value in record.items() if key not in excluded_columns
    }
    payload = json.dumps(filtered_record, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def append_row_hash_to_record_batch(batch: pa.RecordBatch) -> pa.RecordBatch:
    """Append a deterministic row hash column to a record batch.

    Args:
        batch: Record batch that should receive a `_row_hash` column.

    Returns:
        New record batch with `_row_hash` appended as a string column.

    """
    row_hashes = pa.array(
        [compute_row_hash(row) for row in batch.to_pylist()],
        type=pa.string(),
    )
    return batch.append_column("_row_hash", row_hashes)


def _is_missing_table_error(error: Exception) -> bool:
    """Return whether an exception message indicates a missing table."""
    error_message = str(error).lower()
    return "does not exist" in error_message or "not exist" in error_message
