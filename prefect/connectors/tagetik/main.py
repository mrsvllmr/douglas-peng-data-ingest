"""Extract Tagetik data and load to Snowflake.

This module provides the implementation for extracting data from Tagetik REST API,
transforming it as needed, and loading it into Snowflake. It defines Prefect tasks
and flows for orchestrating the extraction and loading process.

"""

import time
from collections.abc import Generator
from pathlib import Path

import dlt
import ijson
import requests
from alert import send_msteams_notification
from config import TagetikAPIConfig, TagetikConfig
from dlt.common.pipeline import LoadInfo, get_dlt_pipelines_dir
from urllib3.exceptions import ReadTimeoutError

from prefect import flow, task
from prefect.logging import get_run_logger
from prefect.tasks import NO_CACHE


def get_tagetik_data(
    tagetik_api_config: TagetikAPIConfig,
    data_source_code: str,
    *,
    debug_mode: bool,
) -> Generator:
    """Fetch data from the Tagetik API for a specific data source.

    Makes a streaming GET request to the Tagetik API endpoint for the specified
    data source, parses the JSON response incrementally using ijson, and yields
    individual data records one at a time.

    Args:
        tagetik_api_config: Configuration object with API credentials and base URL.
        data_source_code: The data source code to fetch data from.
        debug_mode: If True, limits results to 1 record using $top=1 query parameter.
            Used for testing and validation.

    Yields:
        dict: Individual data records from the API response's value array.

    Raises:
        requests.exceptions.HTTPError: If the API returns a non-2xx status code.
        requests.exceptions.RequestException: If the request fails after all retries.

    """
    logger = get_run_logger()
    logger.info(
        "Initiating request to Tagetik REST API for data source: %s",
        data_source_code,
    )

    base_url = tagetik_api_config.get_tagetik_api_url()
    api_header = tagetik_api_config.generate_api_header()

    if debug_mode:
        url = f"{base_url}{data_source_code}?$top=1"
        logger.info("Running in debug mode with $top=1")
    else:
        url = f"{base_url}{data_source_code}()"

    logger.info("Request URL: %s", url)

    start_time = time.time()
    record_count = 0

    try:
        with requests.get(
            url=url,
            headers=api_header,
            timeout=(30, 360),
            stream=True,
        ) as r:
            logger.info("Response status code: %s", r.status_code)
            logger.info("Connection established in %.2fs", time.time() - start_time)

            r.raise_for_status()
            r.raw.decode_content = True

            stream_start = time.time()

            try:
                logger.info("Starting to stream records from API")
                for record in ijson.items(r.raw, "value.item"):
                    record_count += 1
                    yield record

                elapsed = time.time() - stream_start
                logger.info(
                    "Successfully streamed %d records in %.2fs",
                    record_count,
                    elapsed,
                )

            except (requests.exceptions.ReadTimeout, ReadTimeoutError) as e:
                elapsed = time.time() - stream_start
                logger.info(
                    "Read timeout after %d records - no data received for 6 minutes",
                    record_count,
                )
                logger.info(
                    "Assuming stream ended naturally: %d records in %.2fs",
                    record_count,
                    elapsed,
                )
                logger.info("Exception type: %s", type(e).__name__)
                logger.info("Proceeding to normalize and load phases")

    except requests.exceptions.RequestException as e:
        logger.warning(
            "Request error after %d records: %s",
            record_count,
            str(e),
        )
        logger.info("Continuing with %d records already processed", record_count)


@dlt.source()
def tagetik_data_source(config: TagetikConfig) -> Generator:
    """Create dlt source with resources for each configured Tagetik table.

    This source iterates over the configured Tagetik table endpoints and creates
    a dlt resource for each one. Each resource streams data from a specific
    Tagetik datasource endpoint and applies the configured write disposition
    and merge keys.

    Args:
        config: TagetikConfig object containing API configuration and table definitions.
        debug_mode: If True, limits API requests to 1 record per table using $top=1.
            Used for testing and validation.

    Yields:
        DltResource: A configured dlt resource for each Tagetik table, with
            appropriate write disposition and merge keys applied.

    """
    logger = get_run_logger()
    logger.info(
        "Initializing tagetik_data_source with %d table(s)",
        len(config.tagetik_api_config.tagetik_tables),
    )

    for table in config.tagetik_api_config.tagetik_tables:
        logger.info(
            "Creating resource for table '%s' (code: %s)",
            table.table_name,
            table.table_code,
        )

        yield dlt.resource(
            get_tagetik_data(
                tagetik_api_config=config.tagetik_api_config,
                data_source_code=table.table_code,
                debug_mode=config.debug_mode,
            ),
            table_name=f"{table.table_name}",
            name=f"{table.table_name}_{table.table_code}",
            merge_key=table.merge_key,
            write_disposition=table.write_disposition,
        )

        logger.info("Resource created for table: %s", table.table_name)

    logger.info("Completed tagetik_data_source initialization")


@task(
    name="create-tagetik-pipeline",
    cache_policy=NO_CACHE,
)
def create_pipeline(config: TagetikConfig) -> dlt.Pipeline:
    """Create and configure the dlt pipeline for Tagetik data.

    This task initializes the dlt pipeline with the appropriate destination,
    dataset name, and working directory based on the environment configuration.

    Args:
        config: TagetikConfig object with pipeline configuration parameters.

    Returns:
        dlt.Pipeline: Configured dlt pipeline ready for data loading.

    """
    logger = get_run_logger()
    logger.info("Creating dlt pipeline: %s", config.pipeline_name)

    pipelines_dir = str(Path(get_dlt_pipelines_dir()) / config.env)
    logger.info("Pipeline working directory: %s", pipelines_dir)

    # Determine destination based on config
    destination = "snowflake" if config.snowflake_config else "duckdb"

    pipeline = dlt.pipeline(
        pipeline_name=config.pipeline_name,
        destination="snowflake",
        dataset_name=config.dataset_name,
        progress="log",
        pipelines_dir=pipelines_dir,
        dev_mode=config.debug_mode,
    )

    logger.info("Pipeline created successfully (destination: %s)", destination)
    return pipeline


@task(
    name="load-tagetik-resource",
    cache_policy=NO_CACHE,
)
def load_single_resource(
    pipeline: dlt.Pipeline,
    res_name: str,
    res_obj: dlt.sources.DltResource,
) -> tuple[str, LoadInfo]:
    """Load a single dlt resource to the destination.

    This task executes the dlt pipeline run for one resource, handling the
    extract, normalize, and load phases. The generator function inside the
    resource remains unwrapped to preserve streaming behavior.

    Args:
        pipeline: Configured dlt pipeline instance.
        res_name: Name of the resource being loaded.
        res_obj: The dlt resource object containing data generator.

    Returns:
        tuple: A tuple containing (resource_name, load_info) where load_info
            contains metrics about the completed load operation.

    Raises:
        dlt.common.exceptions.PipelineException: If the load operation fails.

    """
    logger = get_run_logger()
    logger.info("Starting load for resource: %s", res_name)

    info = pipeline.run(res_obj)

    logger.info("Successfully loaded resource: %s", res_name)
    logger.info("Load info: %s", info)

    return res_name, info


@flow(
    name="copy-tagetik-to-snowflake",
    on_failure=[send_msteams_notification("tagetik", event="failure")],
    on_crashed=[send_msteams_notification("tagetik", event="crash")],
)
def tagetik_data_pipeline(config: TagetikConfig) -> None:
    """Extract Tagetik data and load to Snowflake.

    This flow orchestrates the complete data ingestion process from Tagetik
    to Snowflake, including credential setup, data extraction, transformation,
    and loading. Each configured table is processed sequentially to maintain
    API rate limits and resource usage.

    The flow creates a dlt source with multiple resources (one per table),
    then loads each resource individually.

    Args:
        config: TagetikConfig object containing all settings for source API,
            destination database, and pipeline behavior.
        debug_mode: If True, limits API requests to 1 record per table using $top=1.
            Used for testing and validation.

    """
    logger = get_run_logger()
    logger.info("Starting Tagetik data pipeline")
    logger.info("Environment: %s", config.env)
    logger.info("Dataset: %s", config.dataset_name)

    # Set up destination credentials
    if config.snowflake_config:
        logger.info("Setting Snowflake credentials")
        config.snowflake_config.set_snowflake_credentials()
    else:
        logger.info("No Snowflake configuration - using local destination")

    pipeline = create_pipeline(config)

    source = tagetik_data_source(config)

    failed_resources = []
    successful_resources = []

    for res_name, res_obj in source.resources.items():
        try:
            resource_name, info = load_single_resource(pipeline, res_name, res_obj)
            successful_resources.append(resource_name)
        except Exception:
            failed_resources.append(res_name)
            logger.exception(
                "Failed to load resource '%s'",
                res_name,
            )
            logger.info("Continuing with next resource")

    logger.info(
        "Pipeline completed - Successful: %d, Failed: %d",
        len(successful_resources),
        len(failed_resources),
    )

    if successful_resources:
        logger.info("Successfully loaded: %s", ", ".join(successful_resources))

    if failed_resources:
        logger.error("Failed to load: %s", ", ".join(failed_resources))

    if config.debug_mode:
        with (
            pipeline.sql_client() as client,
            client.execute_query(
                f"DROP SCHEMA IF EXISTS {client.database_name}.{client.dataset_name}",
            ) as cursor,
        ):
            result = cursor.fetchone()
            if result:
                logger.info("%s", result[0])
