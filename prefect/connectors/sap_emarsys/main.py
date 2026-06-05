"""Copy data from BigQuery Emarsys to Snowflake using EXPORT DATA to GCS."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import dlt
from alert import send_msteams_notification
from dlt import Pipeline
from dlt.common.pipeline import LoadInfo, get_dlt_pipelines_dir
from source import export_table_to_gcs, gcs_parquet_source
from state import get_cursor_value_for_export
from utils import cleanup_pipeline

from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE
from prefect.exceptions import PrefectException

if TYPE_CHECKING:
    from config import BigqueryEmarsysConfig, BigQueryExportTable
    from dlt.extract import DltSource
else:
    import config as connector_config
    from dlt import extract as dlt_extract

    BigqueryEmarsysConfig = connector_config.BigqueryEmarsysConfig
    BigQueryExportTable = connector_config.BigQueryExportTable
    DltSource = dlt_extract.DltSource


@task(
    name="Load-table-to-snowflake",
    retries=2,
    retry_delay_seconds=5,
    cache_policy=NO_CACHE,
)
def load_to_snowflake(
    pipeline: Pipeline,
    source: DltSource,
    config: BigqueryEmarsysConfig,
) -> LoadInfo:
    """Load exported parquet files into Snowflake via dlt pipeline.

    Supports optional split incremental loading, which runs multiple pipeline
    executions in a loop until no new GCS files remain. Each iteration processes
    at most ``table.split_loading_max_items`` pages of files (configured on the
    source via ``add_limit`` before the read_parquet pipe).

    Args:
        pipeline: dlt pipeline used to load data.
        source: dlt source to run.
        config: Connector configuration.

    Returns:
        LoadInfo: dlt load metadata.

    """
    logger = get_run_logger()

    if not config.split_incremental_loading:
        if config.refresh_mode:
            return pipeline.run(
                data=source,
                refresh=config.refresh_mode,
                schema_contract=config.bigquery_config.schema_contract,
                loader_file_format="parquet",
            )
        return pipeline.run(
            data=source,
            schema_contract=config.bigquery_config.schema_contract,
            loader_file_format="parquet",
        )

    # Split incremental loading: loop pipeline.run() until no new files remain.
    # The filesystem resource has add_limit(max_items=table.split_loading_max_items)
    # applied (before the read_parquet pipe) so each call processes at most
    # split_loading_max_items pages. Files are returned in ascending modification_date
    # order, so each call picks up where the previous one left off.
    logger.info("Split incremental loading enabled for source.")

    load_info: LoadInfo
    iteration = 0

    while True:
        iteration += 1
        load_info = pipeline.run(
            data=source,
            refresh=config.refresh_mode if iteration == 1 else None,
            schema_contract=config.bigquery_config.schema_contract,
            loader_file_format="parquet",
        )
        logger.info(
            "Split load iteration %d complete: is_empty=%s",
            iteration,
            load_info.is_empty,
        )
        if load_info.is_empty:
            break

    return load_info


@task(
    name="Process-SAP-Emarsys-table",
    task_run_name="process-{table.table_name}",
)
def process_table(
    config: BigqueryEmarsysConfig,
    table: BigQueryExportTable,
) -> LoadInfo:
    """Process one table end-to-end from BigQuery export to Snowflake load.

    Args:
        config: Connector configuration.
        table: Table configuration to process.

    Returns:
        LoadInfo: dlt load metadata.

    """
    logger = get_run_logger()
    pipeline_name = f"{config.pipeline_name}_{table.table_name}"
    pipelines_dir = str(Path(get_dlt_pipelines_dir()) / config.env)

    logger.info(
        "Creating dlt pipeline %s for table %s in directory %s.",
        pipeline_name,
        table.table_name,
        pipelines_dir,
    )
    pipeline = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="snowflake",
        dataset_name=config.dataset_name,
        pipelines_dir=pipelines_dir,
        dev_mode=config.dev_mode,
        progress="log",
    )

    logger.info(
        "Syncing destination state for pipeline %s.",
        pipeline.pipeline_name,
    )
    pipeline.sync_destination()

    cursor_value = get_cursor_value_for_export(
        pipeline,
        table,
        refresh_mode=config.refresh_mode,
    )
    logger.info(
        "Resolved export cursor for table %s: %s",
        table.table_name,
        cursor_value,
    )

    bq_client = config.bigquery_config.get_client()
    run_id = export_table_to_gcs(config, table, cursor_value, bq_client)

    gcs_credentials = config.bigquery_config.get_credentials()
    source = gcs_parquet_source(config, table, run_id, gcs_credentials)
    load_info = load_to_snowflake(pipeline, source, config)

    if config.integration_test_mode:
        logger.info("Integration test mode enabled. Cleaning up pipeline schema.")
        cleanup_pipeline(pipeline)

    return load_info


@flow(
    name="copy_sap_emarsys_to_snowflake",
    log_prints=True,
    on_failure=[send_msteams_notification("sap_emarsys", event="failure")],
    on_crashed=[send_msteams_notification("sap_emarsys", event="crash")],
)
def copy_sap_emarsys_to_snowflake(
    config: BigqueryEmarsysConfig,
) -> None:
    """Copy configured BigQuery Emarsys tables into Snowflake.

    Args:
        config: Connector configuration.

    Raises:
        PrefectException: Raised after processing all tables when at least one
            table failed.

    """
    logger = get_run_logger()
    config.snowflake_config.set_snowflake_credentials()

    failed_tables: list[str] = []
    succeeded_tables = 0
    total_tables = len(config.bigquery_config.tables)

    for table in config.bigquery_config.tables:
        logger.info("Starting table processing for %s.", table.table_name)
        try:
            load_info = process_table(config, table)
            succeeded_tables += 1
            logger.info("Finished table %s: %s", table.table_name, str(load_info))
        except Exception:
            failed_tables.append(table.table_name)
            logger.exception(
                "Failed processing table %s. Continuing with next table.",
                table.table_name,
            )

    failed_count = len(failed_tables)
    logger.info(
        "Flow summary: total_tables=%s succeeded=%s failed=%s",
        total_tables,
        succeeded_tables,
        failed_count,
    )

    if failed_tables:
        failed_tables_str = ", ".join(failed_tables)
        error_message = (
            f"Flow completed with {failed_count} failed table(s): {failed_tables_str}"
        )
        logger.error(error_message)
        raise PrefectException(error_message)
