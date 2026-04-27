"""Loads data."""

import datetime as dt
from collections.abc import Generator
from pathlib import Path
from typing import Any

import dlt
import sqlalchemy as sa
from alert import send_msteams_notification
from config import (
    BigqueryEmarsysConfig,
)
from dlt import Pipeline
from dlt.common.pipeline import LoadInfo, get_dlt_pipelines_dir
from dlt.extract import Incremental
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.sources import DltResource
from dlt.sources.sql_database import sql_table
from prefect_gcp import GcpCredentials
from sqlalchemy import Select, Table, create_engine, select

from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE
from prefect.exceptions import PrefectException
from prefect.runtime import task_run


def query_adapter_callback(
    query: Select,
    table: Table,
    incremental: Incremental[Any] | None = None,  # noqa: ARG001
    engine=None,  # noqa: ANN001, ARG001
) -> Select[Any]:
    """Adapt the query to convert ARRAY columns to JSON strings.

    This function modifies the query to convert ARRAY columns to JSON strings
    using the `TO_JSON_STRING` function. It also skips columns that are part
    of an ARRAY type to avoid duplication in the output.

    It also adds the where clause from the original query to the new query,
    ensuring that the filtering conditions are preserved.

    This is necessary otherwise we would have tu use `UNNEST` to flatten
    the ARRAY columns, which is not supported by dlt.

    Args:
        query (Select): The SQLAlchemy query to adapt.
        table (Table): The SQLAlchemy table object representing the table being
            queried.
        incremental (Incremental[Any] | None, optional): An optional incremental
            object that may contain state information. Defaults to None.
        engine (_type_, optional): The SQLAlchemy engine used to execute the
            query. Defaults to None.

    Returns:
        Select: The adapted SQLAlchemy query with ARRAY columns converted to JSON
            strings.

    """
    logger = get_run_logger()
    logger.debug("Current query: %s", str(query))

    new_columns = []
    array_columns = [col.name for col in query.c if isinstance(col.type, sa.ARRAY)]
    for col in table.c:
        if isinstance(col.type, sa.ARRAY):
            new_columns.append(
                sa.func.TO_JSON_STRING(col).label(f"{col.name}"),
            )
        elif col.name.split(".", 1)[0] not in array_columns:
            new_columns.append(col)
        else:
            logger.debug("Skipping column: %s", col.name)

    if query.whereclause is not None:
        new_query = select(*new_columns).where(query.whereclause)
    else:
        new_query = select(*new_columns)
    logger.info(
        "Adapted query: %s",
        new_query.compile(
            compile_kwargs={"literal_binds": True},
        ),
    )

    return new_query


def type_adapter_callback(sql_type):  # noqa: ANN001, ANN201
    """Adapt the SQL type to a dlt-compatible type.

    This function converts BigQuery STRUCT types to JSON and ARRAY types to
    dlt's ARRAY type. It is necessary because dlt does not support BigQuery's
    STRUCT type directly, and ARRAY types need to be converted to a compatible
    format.

    Args:
        sql_type (_type_): The SQL type to adapt.

    Returns:
        _type_: The adapted SQL type compatible with `dlt`.

    """
    if "STRUCT" in str(sql_type):
        return sa.JSON()
    if "ARRAY" in str(sql_type):
        return sa.ARRAY(sa.String)
    return sql_type


@task(name="Create dlt source object for BigQuery Emarsys")
@dlt.source
def bigquery_emarsys_source(  # noqa: C901, PLR0912, PLR0915
    config: BigqueryEmarsysConfig,
) -> Generator[DltResource]:
    """Create a data load tool (`dlt`) source for Emarsys data in Google BigQuery.

    This function creates a DLT source for extracting Emarsys data from Google BigQuery.
    It handles both full table extractions and incremental loading with optional
    time windowing to manage large tables efficiently.

    Time windowing is especially useful for tables with billions of rows, as it divides
    the extraction into smaller time-based chunks to avoid BigQuery timeouts and
    response size limitations. Each window becomes a separate resource that gets
    loaded independently.

    The function supports the following extraction strategies:
    1. Full table extraction (when no cursor_field is defined)
    2. Standard incremental loading (using a cursor_field without time windows)
    3. Time-windowed incremental loading (using cursor_field with time windows)

    For high-cardinality cursor fields, deduplication is disabled for performance
    reasons by setting the primary_key to an empty tuple.

    Args:
        config (BigqueryEmarsysConfig): Configuration for the BigQuery Emarsys
            connector. This includes settings for BigQuery authentication, table
            specifications, time windowing parameters, chunk sizes, and other
            extraction options.

    Yields:
        Generator[DltResource]: A generator that yields `DltResource` objects
            for each table defined in the configuration. If time windowing is enabled,
            it yields multiple resources for a single table, each covering a specific
            time range.

    Raises:
        PrefectException: If GCP credentials cannot be loaded or other
            credential-related errors occur.
        SQLAlchemyError: If there are issues with database connections or queries.
        ValueError: If configuration parameters are invalid or inconsistent.

    """
    logger = get_run_logger()

    gcp_credentials_block = GcpCredentials.load(
        config.bigquery_config.bigquery_source_block,
    )
    for table in config.bigquery_config.tables:
        engine = create_engine(
            f"bigquery://{gcp_credentials_block.project}/{table.schema}",
            credentials_info=gcp_credentials_block.service_account_info.get_secret_value(),
        )

        table_resource = (
            sql_table(
                backend=table.table_backend,
                credentials=engine,
                chunk_size=config.chunk_size,
                table=table.table_name_with_emarsys_tenant_id,
                type_adapter_callback=type_adapter_callback,
                query_adapter_callback=query_adapter_callback,
                reflection_level="full_with_precision",
                write_disposition=table.write_disposition,
            )
            .add_limit(config.sample_size if not config.is_prod_env else None)
            .with_name(table.table_name)
        )

        try:
            resource_state = dlt.current.source_state(
                source_state_key=config.pipeline_name,
            )["resources"][table_resource.name]
        except KeyError:
            resource_state = {}

        if not resource_state.get("incremental"):
            logger.info(
                "Resource %s is being processed in initial mode (State is empty [%s]).",
                table.table_name,
                table_resource.state,
            )
        elif config.refresh_mode:
            logger.info(
                "Resource %s is being processed in refresh mode. (Refresh mode: %s)",
                table.table_name,
                config.refresh_mode,
            )
        else:
            logger.info(
                "Resource %s is being processed in incremental mode starting from %s.",
                table.table_name,
                resource_state["incremental"][table.cursor_field]["last_value"],
            )

        if table.cursor_field:
            if (
                table.use_time_window
                and table.initial_value
                and (not table_resource.state.get("incremental") or config.refresh_mode)
            ):
                logger.info(
                    "Table %s is configured for time-windowed extraction "
                    "using field %s.",
                    table.table_name,
                    table.cursor_field,
                )

                current_window_start = table.initial_value
                fixed_window_end = (
                    table.end_value if table.end_value else dt.datetime.now(tz=dt.UTC)
                )

                while current_window_start < fixed_window_end:
                    window_incremental_obj = dlt.sources.incremental(
                        cursor_path=table.cursor_field,
                        primary_key=() if table.is_high_cardinality_cursor else None,
                    )

                    current_window_start, current_window_end = (
                        table.calculate_time_window(
                            current_window_start,
                        )
                    )

                    window_incremental_obj.initial_value = table.handle_date_input(
                        current_window_start,
                    )
                    window_incremental_obj.end_value = table.handle_date_input(
                        current_window_end,
                    )

                    incremental_table_resource = table_resource.apply_hints(
                        incremental=window_incremental_obj,
                    )

                    window_resource_name = (
                        f"{table.table_name}__windowed_"
                        f"{current_window_start.strftime('%Y%m%d')}_"
                        f"{current_window_end.strftime('%Y%m%d')}"
                    )

                    current_window_start = current_window_end
                    if current_window_start >= fixed_window_end:
                        logger.info(
                            "Reached the end of the time window. Created final "
                            "resource for table: %s [Range: %s to %s]. (Name: %s)",
                            table.table_name,
                            window_incremental_obj.initial_value,
                            window_incremental_obj.end_value,
                            table.table_name,
                        )
                        window_incremental_obj.end_value = None
                        last_table_resources = incremental_table_resource.apply_hints(
                            incremental=window_incremental_obj,
                        )
                        yield last_table_resources.with_name(table.table_name)
                        break

                    logger.info(
                        "Created time window resource for table: %s "
                        "[Range: %s to %s]. (Name: %s)",
                        table.table_name,
                        window_incremental_obj.initial_value,
                        window_incremental_obj.end_value,
                        window_resource_name,
                    )
                    yield incremental_table_resource.with_name(window_resource_name)

            else:
                incremental_obj = dlt.sources.incremental(
                    cursor_path=table.cursor_field,
                    # By default, a content hash (a hash of the JSON representation
                    # of a row) will be used to deduplicate. This is VERY slow for
                    # high-cardinality cursor fields, so `dlt.sources.incremental` will
                    # inherit the primary key that is set on the resource. We can
                    # disable the deduplication altogether with an empty tuple.
                    primary_key=() if table.is_high_cardinality_cursor else None,
                    range_start=(
                        "open" if table.is_high_cardinality_cursor else "closed"
                    ),
                )

                if not table_resource.state.get("incremental") or config.refresh_mode:
                    incremental_obj.initial_value = table.get_initial_value
                    incremental_obj.end_value = table.get_end_value

                incremental_table_resource = table_resource.apply_hints(
                    incremental=incremental_obj,
                )

                if (
                    incremental_table_resource.state.get("incremental") is None
                    or table.cursor_field is None
                ):
                    last_value = "None"
                else:
                    last_value = incremental_table_resource.state["incremental"][
                        table.cursor_field
                    ]["last_value"]

                logger.info(
                    "Started loading data from resource: %s [Last value: %s].",
                    incremental_table_resource.name,
                    last_value,
                )
                yield incremental_table_resource
        else:
            logger.info(
                "No cursor value provided. "
                "Started loading data for whole table %s for resource: %s.",
                table.table_name,
                table_resource.name,
            )
            yield table_resource


def generate_task_name() -> str:
    """Generate a task name based on the BigQuery table of the current `dlt` resource.

    Returns:
        str: A string representing the task name, which includes the
        resource name and the table name.

    """
    name = task_run.name
    parameters = task_run.parameters
    return f"{name}-{parameters['resource'].name}."


@task(
    name="Load-Emarsys-table",
    description="Loads Emarsys table from BigQuery.",
    task_run_name=generate_task_name,
    cache_policy=NO_CACHE,
)
def run_pipeline(
    pipeline: Pipeline,
    resource: DltResource,
    config: BigqueryEmarsysConfig,
) -> LoadInfo:
    """Run the `dlt` pipeline for a specific resource.

    Args:
        pipeline (Pipeline): The `dlt` pipeline instance to run.
        resource (DltResource): The `DltResource` object representing the
            resource to load data from.
        config (BigqueryEmarsysConfig): Configuration for the BigQuery Emarsys
            connector.

    Returns:
        LoadInfo: An object containing information about the load operation.

    """
    logger = get_run_logger()
    pipeline_args = {
        "data": resource,
        "refresh": config.refresh_mode,
        "schema_contract": config.bigquery_config.schema_contract,
        "loader_file_format": "parquet",
    }

    table_name = get_base_table_name(resource.name)

    if table_name:
        logger.info(
            "Resource %s is windowed. Copying data into base table with name: %s.",
            resource.name,
            table_name,
        )
        pipeline_args["table_name"] = table_name

    return pipeline.run(**pipeline_args)


def get_base_table_name(table_name: str) -> str | None:
    """Extract the base table name from a potentially windowed table name.

    For windowed table names in format 'base_name__windowed_date1_date2',
    returns just the 'base_name' part. For non-windowed table names,
    returns `None`.

    Args:
        table_name (str): The table name to process

    Returns:
        str | None: The base table name without windowing information or `None` if the
            table name is not windowed.

    """
    if "__windowed_" in table_name:
        return table_name.split("__windowed_")[0]
    return None


@flow(
    name="copy_bigquery_emarsys_to_snowflake",
    log_prints=True,
    on_failure=[send_msteams_notification("bigquery_emarsys", event="failure")],
    on_crashed=[send_msteams_notification("bigquery_emarsys", event="crash")],
)
def copy_bigquery_emarsys_to_snowflake(
    config: BigqueryEmarsysConfig,
) -> None:
    """Copy data from BigQuery Emarsys to Snowflake.

    Args:
        config (BigqueryEmarsysConfig): Configuration for the BigQuery Emarsys
            connector.

    Raises:
        RuntimeError: If any of the resources fail to load, the flow will complete
            all tasks but ultimately fail with an error detailing which resources
            failed.

    """
    logger = get_run_logger()
    config.snowflake_config.set_snowflake_credentials()
    pipelines_dir = str(Path(get_dlt_pipelines_dir()) / config.env)
    logger.info("Setting pipelines directory: %s.", pipelines_dir)

    pipeline = dlt.pipeline(
        pipeline_name=config.pipeline_name,
        destination="snowflake",
        dataset_name=config.dataset_name,
        pipelines_dir=pipelines_dir,
        dev_mode=config.dev_mode,
        progress="log",
    )

    logger.info(
        "Syncing state for pipeline %s with destination Snowflake.",
        pipeline.pipeline_name,
    )
    pipeline.sync_destination()

    source = bigquery_emarsys_source(config)
    failed_resources = []

    for res_name, res_obj in source.resources.items():
        try:
            info = run_pipeline(pipeline, res_obj, config)
            logger.info(info)
            logger.info("✅ Finished loading data from resource: %s.", res_name)
        except PipelineStepFailed:
            failed_resources.append(res_name)
            logger.exception(
                "❌ Failed loading data from resource: %s.",
                res_name,
            )
            logger.info("Continuing with the next resource...")

    if config.integration_test_mode:
        logger.info(
            "Integration test mode is enabled. Running pipeline with sample size: %s.",
            config.sample_size,
        )
        with (
            pipeline.sql_client() as client,
            client.execute_query(
                f"DROP SCHEMA IF EXISTS {client.database_name}.{client.dataset_name}",
            ) as cursor,
        ):
            result = cursor.fetchone()
            if result:
                logger.info("%s", result[0])

    # Fail the flow if any resources failed
    if failed_resources:
        failed_resources_str = ", ".join(failed_resources)
        error_message = (
            f"❌ Flow completed with {len(failed_resources)} failed resources: "
            f"{failed_resources_str}"
        )
        logger.error(error_message)
        raise PrefectException(error_message)
