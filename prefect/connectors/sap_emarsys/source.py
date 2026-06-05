"""dlt filesystem source for BigQuery Emarsys parquet exports."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any

import dlt
import pyarrow as pa
import pyarrow.compute as pc
from dlt.sources.filesystem import filesystem, read_parquet
from utils import append_row_hash_to_record_batch, build_run_id, compute_row_hash

from prefect import get_run_logger, task
from prefect.cache_policies import NO_CACHE

if TYPE_CHECKING:
    from collections.abc import Callable

    from config import BigqueryEmarsysConfig, BigQueryExportTable
    from dlt.extract import DltResource
    from google.cloud.bigquery import Client as BigQueryClient


@task(
    name="Export-BigQuery-table-to-GCS",
    task_run_name="export-{table.table_name}",
    retries=3,
    retry_delay_seconds=10,
    cache_policy=NO_CACHE,
)
def export_table_to_gcs(
    config: BigqueryEmarsysConfig,
    table: BigQueryExportTable,
    cursor_value: str | None,
    bq_client: BigQueryClient,
) -> str:
    """Run a BigQuery EXPORT DATA query for one table and wait for completion.

    Args:
        config: Connector configuration.
        table: Table configuration used to build EXPORT SQL.
        cursor_value: Optional cursor value for incremental exports.
        bq_client: Pre-authenticated BigQuery client.

    Returns:
        str: Run identifier used in the export destination path.

    """
    logger = get_run_logger()

    run_id = build_run_id()
    export_sql = table.build_export_query(
        bucket=config.bigquery_config.gcs_export_bucket,
        run_id=run_id,
        cursor_value=cursor_value,
        env=config.env,
    )

    logger.info(
        "Running EXPORT DATA query for table %s with run_id %s.",
        table.table_name,
        run_id,
    )
    logger.info("EXPORT DATA SQL for table %s: %s", table.table_name, export_sql)

    start_time = time.monotonic()
    query_job = bq_client.query(
        export_sql,
        location=config.bigquery_config.bigquery_location,
    )
    query_job.result()
    duration = time.monotonic() - start_time

    logger.info(
        "BigQuery export completed for table %s. job_id=%s duration=%.2fs",
        table.table_name,
        getattr(query_job, "job_id", "unknown"),
        duration,
    )

    return run_id


def _add_row_hash(
    batch: pa.RecordBatch | dict[str, object],
) -> pa.RecordBatch | dict[str, object]:
    """Append _row_hash to an Arrow batch or a dict row.

    Routes Arrow RecordBatch inputs through the vectorised Arrow helper
    and dict-like rows through the single-row hash function.

    Args:
        batch: A PyArrow RecordBatch or a row dict.

    Returns:
        Input with _row_hash appended.

    """
    if isinstance(batch, pa.RecordBatch):
        return append_row_hash_to_record_batch(batch)
    return {**batch, "_row_hash": compute_row_hash(batch)}


def _extract_max_cursor_candidate(
    item: pa.RecordBatch | dict[str, object],
    cursor_field: str,
) -> object | None:
    """Return the maximum cursor value candidate from a batch or row."""
    if isinstance(item, pa.RecordBatch):
        batch: pa.RecordBatch = item
        field_index = batch.schema.get_field_index(cursor_field)
        if field_index < 0:
            return None
        max_scalar = pc.max(batch.column(field_index))
        return None if max_scalar is None else max_scalar.as_py()

    return item.get(cursor_field)


def _save_last_export_cursor_in_state(
    table: BigQueryExportTable,
) -> Callable[[pa.RecordBatch | dict[str, object]], pa.RecordBatch | dict[str, object]]:
    """Create a mapper that persists max cursor value in dlt resource state."""
    cursor_field = getattr(table, "cursor_field", None)

    def _persist_cursor_state(
        item: pa.RecordBatch | dict[str, object],
    ) -> pa.RecordBatch | dict[str, object]:
        if not cursor_field:
            return item

        candidate = _extract_max_cursor_candidate(item, cursor_field)
        if candidate is None:
            return item

        candidate_text = table.format_cursor_value(candidate)
        if candidate_text is None:
            return item

        state = dlt.current.resource_state()
        current_text = state.get("last_export_cursor")
        if current_text is None or candidate_text > str(current_text):
            state["last_export_cursor"] = candidate_text

        return item

    return _persist_cursor_state


@dlt.source
def gcs_parquet_source(
    config: BigqueryEmarsysConfig,
    table: BigQueryExportTable,
    run_id: str,
    gcs_credentials: dict[str, Any],
) -> DltResource:
    """Build a dlt filesystem source for a single run-specific parquet export.

    Args:
        config: Connector configuration containing bucket and performance settings.
        table: Table configuration controlling naming and write disposition.
        run_id: Run identifier used to scope the GCS export path.
        gcs_credentials: Credentials object passed to dlt filesystem.

    Returns:
        Configured dlt resource ready for pipeline.run.

    """
    logger = get_run_logger()

    bucket_url_with_run_id = (
        f"gs://{config.bigquery_config.gcs_export_bucket}/"
        f"{table.table_name_with_emarsys_tenant_id}/{config.env}/{run_id}"
    )
    file_glob = table.file_glob

    logger.info(
        "Creating GCS parquet source for table %s at path %s with glob %s.",
        table.table_name,
        bucket_url_with_run_id,
        file_glob,
    )

    parquet_files = filesystem(
        bucket_url=bucket_url_with_run_id,
        file_glob=file_glob,
        credentials=gcs_credentials,
        files_per_page=table.files_per_page,
    )

    parquet_files = parquet_files.apply_hints(
        incremental=dlt.sources.incremental("modification_date", row_order="asc"),
    )
    logger.info(
        "Applied incremental safety net on modification_date (asc) for table %s.",
        table.table_name,
    )

    if config.integration_test_mode:
        parquet_files = parquet_files.add_limit(
            max_items=table.integration_test_file_limit,
        )
        logger.info(
            "Integration test mode: limiting filesystem resource to %d files "
            "for table %s.",
            table.integration_test_file_limit,
            table.table_name,
        )

    if config.split_incremental_loading:
        parquet_files = parquet_files.add_limit(
            max_items=table.split_loading_max_items,
        )
        logger.info(
            "Applied split loading limit of %d pages (files_per_page=%d) to "
            "filesystem resource for table %s.",
            table.split_loading_max_items,
            table.files_per_page,
            table.table_name,
        )

    resource = (
        parquet_files | read_parquet(**config.dlt_performance.read_parquet_kwargs)
    ).with_name(table.table_name)

    if getattr(table, "cursor_field", None):
        resource = resource.add_map(_save_last_export_cursor_in_state(table))
        logger.info(
            "Enabled custom resource_state cursor persistence "
            "for table %s on field %s.",
            table.table_name,
            table.cursor_field,
        )

    match table.write_disposition:
        case "merge":
            if table.primary_key:
                resource = resource.apply_hints(
                    write_disposition="merge",
                    primary_key=table.primary_key,
                )
                logger.info(
                    "Applied write disposition %s to table %s with primary key %s.",
                    "merge",
                    table.table_name,
                    table.primary_key,
                )
            else:
                resource = resource.add_map(_add_row_hash)
                resource = resource.apply_hints(
                    write_disposition="merge",
                    primary_key="_row_hash",
                )
                logger.info(
                    "Applied write disposition %s to table %s with synthetic "
                    "primary key %s.",
                    "merge",
                    table.table_name,
                    "_row_hash",
                )
        case "append":
            resource = resource.apply_hints(write_disposition="append")
            logger.info(
                "Applied write disposition %s to table %s.",
                "append",
                table.table_name,
            )
        case "replace":
            resource = resource.apply_hints(write_disposition="replace")
            logger.info(
                "Applied write disposition %s to table %s.",
                "replace",
                table.table_name,
            )

    # @dlt.source wraps this returned resource in a source object at runtime.
    return resource
