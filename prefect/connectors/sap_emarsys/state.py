"""State helpers for BigQuery Emarsys export cursor management."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import dlt
    from config import BigQueryExportTable

from utils import _is_missing_table_error

from prefect import get_run_logger


def get_cursor_value_for_export(
    pipeline: dlt.Pipeline,
    table: BigQueryExportTable,
    refresh_mode: str | None = None,
    source_name: str = "gcs_parquet_source",
) -> str | None:
    """Resolve cursor value for the next export statement.

    Reads `last_export_cursor` from pipeline state and falls back to the
    configured initial value if state has not been persisted yet. For refresh
    runs and end_date backfills, persisted cursor state is intentionally ignored
    so the effective lower bound is deterministic.

    Args:
        pipeline: dlt pipeline whose state should be read.
        table: Table configuration containing cursor metadata.
        refresh_mode: Optional dlt refresh mode used for this run.
        source_name: dlt source name used as key in pipeline state.

    Returns:
        Cursor value string or None when table is not incremental.

    """
    logger = get_run_logger()

    if not table.cursor_field:
        logger.info(
            "Table %s has no cursor_field configured. Export will run without cursor.",
            table.table_name,
        )
        return None

    logger.debug(
        "Reading last_export_cursor for table %s from source %s.",
        table.table_name,
        source_name,
    )

    has_end_date = getattr(table, "end_value", None) is not None

    if has_end_date or refresh_mode:
        # end_value backfills follow dlt incremental end_value semantics and must
        # stay stateless, and refresh runs should not consume soon-to-be-cleared
        # source state from before pipeline.run(refresh=...) starts.
        fallback_cursor = table.format_cursor_value(table.initial_value)
        logger.info(
            "Ignoring stored cursor for table %s (refresh_mode=%s, end_value=%s). "
            "Using initial_value fallback: %s",
            table.table_name,
            refresh_mode,
            has_end_date,
            fallback_cursor,
        )
        return fallback_cursor

    try:
        # dlt stores source state by source_name -> resources -> table_name.
        cursor_value = pipeline.state["sources"][source_name]["resources"][
            table.table_name
        ]["last_export_cursor"]
    except KeyError:
        cursor_value = None

    if cursor_value is not None:
        logger.info(
            "Using last_export_cursor from state for table %s: %s",
            table.table_name,
            cursor_value,
        )
        return str(cursor_value)

    fallback_cursor = table.format_cursor_value(table.initial_value)
    logger.info(
        "No stored cursor found for table %s. Falling back to initial_value: %s",
        table.table_name,
        fallback_cursor,
    )
    return fallback_cursor


def save_cursor_value_for_export(
    pipeline: dlt.Pipeline,
    table: BigQueryExportTable,
    source_name: str = "gcs_parquet_source",
) -> None:
    """Store latest table cursor in managed pipeline state.

    Args:
        pipeline: dlt pipeline used for state updates.
        table: Table configuration containing cursor metadata.
        source_name: dlt source name used as key in pipeline state.

    """
    logger = get_run_logger()

    if not table.cursor_field:
        logger.info(
            "Skipping cursor persistence for table %s because cursor_field is empty.",
            table.table_name,
        )
        return

    if getattr(table, "end_value", None) is not None:
        # end_value runs are stateless backfills; persisting a new cursor would
        # mutate steady-state incremental progress for regular runs.
        logger.info(
            "Skipping cursor persistence for table %s because end_value is set.",
            table.table_name,
        )
        return

    query = f"SELECT MAX({table.cursor_field}) FROM {table.table_name}"  # noqa: S608
    logger.info("Executing cursor query for table %s: %s", table.table_name, query)

    try:
        with pipeline.sql_client() as client:
            result = client.execute_sql(query)
    except Exception as error:
        if _is_missing_table_error(error):
            logger.warning(
                "Skipping cursor persistence for table %s because it does not exist "
                "yet in destination: %s",
                table.table_name,
                error,
            )
            return
        raise

    latest_cursor = None
    if result and result[0]:
        latest_cursor = result[0][0]

    if latest_cursor is None:
        logger.info("No cursor value returned for table %s.", table.table_name)
        return

    cursor_to_store = str(latest_cursor)
    with pipeline.managed_state() as state:
        # Ensure nested source/resource keys exist before writing the cursor value.
        state.setdefault("sources", {}).setdefault(source_name, {}).setdefault(
            "resources",
            {},
        ).setdefault(table.table_name, {})["last_export_cursor"] = cursor_to_store

    logger.info(
        "Stored last_export_cursor for table %s: %s",
        table.table_name,
        cursor_to_store,
    )
