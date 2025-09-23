"""Extract Adobe Analytics data from GCS and load to Snowflake.

This module provides the implementation for extracting Adobe Analytics data feeds
from Google Cloud Storage, transforming them, and loading them into Snowflake.
It defines Prefect tasks and flows for orchestrating the extraction and loading process.

Example:
    To run the flow:

    ```python
    from prefect.connectors.adobe_analytics_dlt.main import (
        copy_adobe_analytics_datafeeds_to_snowflake,
    )
    from prefect.connectors.adobe_analytics_dlt.config import AdobeAnalyticsConfig

    config = AdobeAnalyticsConfig(...)
    result = copy_adobe_analytics_datafeeds_to_snowflake(config)
    ```

Attributes:
    None

"""

import tarfile
from collections.abc import Iterator
from pathlib import Path

import dlt
from config import LOOKUP_FILES, AdobeAnalyticsConfig
from dlt.common.pipeline import LoadInfo, get_dlt_pipelines_dir
from dlt.common.schema.typing import TColumnSchema
from dlt.common.storages.fsspec_filesystem import FileItemDict
from dlt.sources import DltResource, DltSource, TDataItems
from dlt.sources.filesystem import filesystem
from schema import get_columns
from utils import (
    cleanup_pipeline,
    copy_files_to_local_dir,
    process_column_headers_file,
    process_device_class_file,
    process_tsv_file,
    query_column_headers,
)

from prefect import flow, get_run_logger, task


@task(name="Extract Adobe Analytics Lookup Files from GCS")
@dlt.source
def adobe_analytics_lookup_files(
    config: AdobeAnalyticsConfig,
) -> list[DltResource]:
    """Extract Adobe Analytics files from GCS bucket and prepare for loading.

    Args:
        config (AdobeAnalyticsConfig): Adobe Analytics configuration object

    Returns:
        list[DltResource]: Configured dlt resources for loading

    """
    logger = get_run_logger()

    gcs_credentials = config.get_gcs_credentials()
    bucket_url = config.get_gcs_url()
    pattern = config.gcs_config.get_file_glob_pattern(config.tenant_id)

    logger.info("Configuring extraction from %s with pattern %s.", bucket_url, pattern)

    lookup_files = filesystem(
        bucket_url=bucket_url,
        file_glob=f"{pattern}.tar.gz",
        credentials=gcs_credentials,
    )

    if config.gcs_config.incremental:
        logger.info("Configuring incremental loading based on file modification date.")

        lookup_files = lookup_files.apply_hints(
            incremental=dlt.sources.incremental(
                cursor_path="modification_date",
                initial_value=config.gcs_config.initial_value,
                end_value=config.gcs_config.end_value,
            ),
        )

    resources = []
    for file in LOOKUP_FILES:
        lookup_files_pipe = lookup_files | read_lookup_files(
            file,
            columns=get_columns(file),
        )
        renamed_lookup_resource = lookup_files_pipe.with_name(
            f"{config.friendly_tenant_id}_{file.replace('.tsv', '')}",
        )
        replaced_lookup_resource = renamed_lookup_resource.apply_hints(
            write_disposition="replace",
        )
        resources.append(replaced_lookup_resource)

    return resources


@dlt.transformer(standalone=True)
def read_lookup_files(
    items: Iterator[FileItemDict],
    file_name: str,
    columns: list[TColumnSchema],
) -> Iterator[TDataItems]:
    """Process the latest Adobe Analytics lookup file and extract its contents.

    Args:
        items (Iterator[FileItemDict]): Iterator of FileItemDict objects
        file_name (str): Name of the TSV file to process
        columns (list[TColumnSchema]): List of column schemas for the file

    Yields:
        TDataItems: Parsed records from the TSV file

    """
    latest_file_obj = max(items, key=lambda x: x["modification_date"])

    logger = get_run_logger()
    logger.info("Processing latest file: %s", latest_file_obj["file_name"])

    with (
        latest_file_obj.open("rb") as tar_stream,
        tarfile.open(fileobj=tar_stream, mode="r") as tar,
    ):
        for member in tar.getmembers():
            if not member.isfile() or member.name != file_name:
                continue

            logger.info("Processing TSV file inside tar.gz: %s", file_name)
            extracted_file = tar.extractfile(member)

            if extracted_file is None:
                logger.warning("Failed to extract file: %s", member.name)
                continue

            with extracted_file as tsv_file:
                if file_name == "column_headers.tsv":
                    yield from process_column_headers_file(tsv_file, latest_file_obj)
                else:
                    yield from process_tsv_file(tsv_file, latest_file_obj, columns)

            break


@task(name="Extract Adobe Analytics Data Files from GCS")
@dlt.source
def adobe_analytics_data_files(
    config: AdobeAnalyticsConfig,
    columns: list[TColumnSchema],
) -> DltResource:
    """Extract Adobe Analytics files from GCS bucket and prepare for loading.

    Args:
        config (AdobeAnalyticsConfig): Adobe Analytics configuration object
        columns (list[TColumnSchema]): Column schemas for the data files

    Returns:
        DltResource: Configured dlt resource for loading

    """
    logger = get_run_logger()

    gcs_credentials = config.get_gcs_credentials()
    bucket_url = config.get_gcs_url()
    pattern = config.gcs_config.get_file_glob_pattern(config.tenant_id)

    logger.info("Configuring extraction from %s with pattern %s.", bucket_url, pattern)

    data_files = filesystem(
        bucket_url=bucket_url,
        file_glob=f"{pattern}.tsv.gz",
        credentials=gcs_credentials,
    )

    if config.gcs_config.incremental:
        logger.info("Configuring incremental loading based on file modification date.")

        data_files.apply_hints(
            incremental=dlt.sources.incremental(
                cursor_path="modification_date",
                initial_value=config.gcs_config.initial_value,
                end_value=config.gcs_config.end_value,
            ),
        )

    if not data_files.state.get("incremental") or config.refresh_mode:
        msg = f"Initial Run/Refresh Mode active ({config.refresh_mode})"
    else:
        msg = (
            "Incremental update starting from "
            f"{data_files.state['incremental']['modification_date']['last_value']}"
        )

    logger.info(
        "Started loading data from resource: %s [%s].",
        f"{config.friendly_tenant_id}_raw_data",
        msg,
    )

    if config.copy_files_to_local_dir:
        logger.info("Copying files to local directory before processing…")
        data_files = data_files.add_map(copy_files_to_local_dir)

    return (data_files | read_data_files(columns)).with_name(
        f"{config.friendly_tenant_id}_raw_data",
    )


@task(name="Extract Adobe Analytics Device Class Files from GCS")
@dlt.source
def adobe_analytics_device_class(
    config: AdobeAnalyticsConfig,
) -> DltResource:
    """Extract Adobe Analytics device class files from GCS bucket.

    Args:
        config (AdobeAnalyticsConfig): Adobe Analytics configuration object

    Returns:
        DltResource: Configured dlt resource for loading

    """
    logger = get_run_logger()

    gcs_credentials = config.get_gcs_credentials()
    bucket_url = config.get_gcs_url()
    pattern = config.gcs_config.get_file_glob_pattern()

    logger.info("Configuring extraction from %s with pattern %s.", bucket_url, pattern)

    device_class_files = filesystem(
        bucket_url=bucket_url,
        file_glob=pattern,
        credentials=gcs_credentials,
    )

    if config.gcs_config.incremental:
        logger.info("Configuring incremental loading based on file modification date.")

        device_class_files = device_class_files.apply_hints(
            incremental=dlt.sources.incremental(
                cursor_path="modification_date",
                initial_value=config.gcs_config.initial_value,
                end_value=config.gcs_config.end_value,
            ),
        )

    if config.copy_files_to_local_dir:
        logger.info("Copying files to local directory before processing…")
        device_class_files = device_class_files.add_map(copy_files_to_local_dir)

    return (device_class_files | read_device_class_files()).with_name("device_class")


@dlt.transformer(standalone=True)
def read_device_class_files(
    items: Iterator[FileItemDict],
) -> Iterator[TDataItems]:
    """Read device class CSV files and yield records.

    Processes CSV files containing device class information from Adobe Analytics.

    Args:
        items (Iterator[FileItemDict]): Iterator of FileItemDict objects

    Yields:
        TDataItems: Processed records from the CSV files as PyArrow tables

    """
    logger = get_run_logger()

    for file_obj in items:
        logger.info("Processing device class file: %s", file_obj["file_name"])

        with file_obj.open("rb") as csv_file:
            yield from process_device_class_file(csv_file, file_obj)


@dlt.transformer(standalone=True)
def read_data_files(
    items: Iterator[FileItemDict],
    columns: list[TColumnSchema],
) -> Iterator[TDataItems]:
    """Read gzipped TSV files and yield records.

    Processes files from Adobe Analytics data feeds. First, it separates files by
    MIME type (TAR archives and TSV files), then extracts column headers from the
    latest TAR file and applies them to parse the TSV data files.

    Args:
        items (Iterator[FileItemDict]): Iterator of FileItemDict objects containing
            file metadata and access methods
        columns (list[TColumnSchema]): Column schemas to use for parsing the TSV files

    Yields:
        TDataItems: Processed records from the TSV files as PyArrow tables

    """
    logger = get_run_logger()

    for file_obj in items:
        logger = get_run_logger()
        logger.info("Processing file: %s", file_obj["file_name"])

        with file_obj.open("rb") as tsv_file:
            yield from process_tsv_file(tsv_file, file_obj, columns)


@task(name="Load Data to Snowflake")
def load_to_snowflake(
    pipeline: dlt.Pipeline,
    source: DltSource,
    config: AdobeAnalyticsConfig,
) -> LoadInfo:
    """Load the extracted data to Snowflake.

    Args:
        pipeline (dlt.Pipeline): The dlt pipeline instance to use for loading
        source (DltSource): The dlt source containing resources to load
        config (AdobeAnalyticsConfig): Adobe Analytics configuration object

    Returns:
        LoadInfo: Load information with metrics about the load operation

    """
    pipeline_args = {
        "data": source,
        "schema_contract": config.snowflake_config.schema_contract,
        "loader_file_format": "parquet",
    }

    if config.refresh_mode:
        pipeline_args["refresh"] = config.refresh_mode

    return pipeline.run(**pipeline_args)


@flow(name="copy-adobe-analytics-datafeeds-to-snowflake")
def copy_adobe_analytics_datafeeds_to_snowflake(
    config: AdobeAnalyticsConfig,
) -> LoadInfo:
    """Extract TSV files from GCS and load to Snowflake.

    Args:
        config (AdobeAnalyticsConfig): Adobe Analytics configuration object

    Returns:
        LoadInfo: Load information with metrics about the load operation

    """
    logger = get_run_logger()
    logger.info(
        "Starting GCS TSV to Snowflake extraction flow for table %s",
        config.tenant_id,
    )
    config.snowflake_config.set_snowflake_credentials()
    pipelines_dir = str(Path(get_dlt_pipelines_dir()) / config.env)
    logger.info("Setting pipelines directory: %s.", pipelines_dir)

    pipeline_name = (
        "adobe_analytics_device_class"
        if config.process_device_class
        else f"adobe_analytics_{config.friendly_tenant_id}"
    )

    pipeline = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination="snowflake",
        dataset_name=config.dataset_name,
        pipelines_dir=pipelines_dir,
        dev_mode=config.dev_mode,
        progress="log",
    )

    if config.process_device_class:
        device_class_resources = adobe_analytics_device_class(config)
        load_info = load_to_snowflake(pipeline, device_class_resources, config)
        logger.info("✅ Device class files loaded successfully: %s", str(load_info))

    else:
        lookup_file_resources = adobe_analytics_lookup_files(config)
        load_info = load_to_snowflake(pipeline, lookup_file_resources, config)
        logger.info("✅ Lookup files loaded successfully: %s", str(load_info))

        column_schemas = query_column_headers(pipeline, config)
        data_file_resources = adobe_analytics_data_files(config, column_schemas)
        load_info = load_to_snowflake(pipeline, data_file_resources, config)
        logger.info("✅ Data files loaded successfully: %s", str(load_info))

    if config.integration_test_mode:
        cleanup_pipeline(pipeline)

    return load_info
