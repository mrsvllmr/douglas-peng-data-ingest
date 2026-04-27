"""Extract Message Broker data from GCS and load to Snowflake.

This module provides the implementation for extracting Message Broker JSON files
from Google Cloud Storage, transforming them, and loading them into Snowflake.
It defines Prefect tasks and flows for orchestrating the extraction and loading process.

Example:
    To run the flow:

    ```python
    from prefect.connectors.message_broker_dlt.main import (
        copy_message_broker_to_snowflake,
    )
    from prefect.connectors.message_broker_dlt.config import MessageBrokerConfig

    config = MessageBrokerConfig(...)
    result = copy_message_broker_to_snowflake(config)
    ```

"""

from collections.abc import Iterator
from pathlib import Path

import dlt
from alert import send_msteams_notification
from config import MessageBrokerConfig
from dlt.common.pipeline import LoadInfo, get_dlt_pipelines_dir
from dlt.sources import DltResource, DltSource
from dlt.sources.filesystem import filesystem
from utils import cleanup_pipeline, copy_files_to_local_dir, read_json_files

from prefect import flow, get_run_logger, task


@task()
@dlt.source(max_table_nesting=0)
def message_broker_source(
    config: MessageBrokerConfig,
) -> Iterator[DltResource]:
    """Extract Message Broker JSON files from GCS bucket and prepare for loading.

    Args:
        config (MessageBrokerConfig): Message Broker configuration object

    Returns:
        Iterator[DltResource]: Configured dlt resources for loading

    """
    logger = get_run_logger()

    gcs_credentials = config.get_gcs_credentials()

    for message_type in config.messages_types:
        logger.info("Preparing to extract message type: %s", message_type)
        bucket_url = config.get_gcs_url()
        pattern = config.gcs_config.get_file_glob_pattern(message_type)

        logger.info(
            "Configuring extraction from %s with pattern %s.",
            bucket_url,
            pattern,
        )

        json_files = filesystem(
            bucket_url=bucket_url,
            file_glob=pattern,
            credentials=gcs_credentials,
        )

        if config.gcs_config.incremental:
            logger.info(
                "Configuring incremental loading based on file modification date.",
            )

            json_files.apply_hints(
                incremental=dlt.sources.incremental(
                    cursor_path="modification_date",
                    initial_value=config.gcs_config.initial_value,
                    end_value=config.gcs_config.end_value,
                ),
            )

        if not json_files.state.get("incremental") or config.refresh_mode:
            msg = f"Initial Run/Refresh Mode active ({config.refresh_mode})"
        else:
            msg = (
                "Incremental update starting from "
                f"{json_files.state['incremental']['modification_date']['last_value']}"
            )

        logger.info(
            "Started loading data from resource: %s [%s].",
            f"{message_type.lower()}",
            msg,
        )

        if config.copy_files_to_local_dir:
            logger.info("Copying files to local directory before processing…")
            json_files = json_files.add_map(copy_files_to_local_dir)

        table_name = config.message_type_table_name_mapping.get(
            message_type,
            message_type.lower(),
        )

        yield (json_files | read_json_files()).with_name(table_name)


@task()
def load_to_snowflake(
    pipeline: dlt.Pipeline,
    source: DltSource,
    config: MessageBrokerConfig,
) -> LoadInfo:
    """Load the extracted data to Snowflake.

    Args:
        pipeline (dlt.Pipeline): The dlt pipeline instance to use for loading
        source (DltSource): The dlt source containing resources to load
        config (MessageBrokerConfig): Message Broker configuration object

    Returns:
        LoadInfo: Load information with metrics about the load operation

    """
    pipeline_args = {
        "data": source,
        "schema_contract": config.snowflake_config.schema_contract,
        "loader_file_format": "jsonl",
        "write_disposition": config.snowflake_config.write_disposition,
    }

    if config.refresh_mode:
        pipeline_args["refresh"] = config.refresh_mode

    return pipeline.run(**pipeline_args)


@flow(
    name="copy-message-broker-to-snowflake",
    on_failure=[send_msteams_notification("message_broker_dlt", event="failure")],
    on_crashed=[send_msteams_notification("message_broker_dlt", event="crash")],
)
def copy_message_broker_to_snowflake(
    config: MessageBrokerConfig,
) -> LoadInfo:
    """Extract JSON files from GCS and load to Snowflake.

    Args:
        config (MessageBrokerConfig): Message Broker configuration object

    Returns:
        LoadInfo: Load information with metrics about the load operation

    """
    logger = get_run_logger()
    logger.info(
        "Starting to extract JSON files from GCS to Snowflake extraction flow "
        "for message types %s",
        config.messages_types,
    )
    config.snowflake_config.set_snowflake_credentials()
    pipelines_dir = str(Path(get_dlt_pipelines_dir()) / config.env)
    logger.info("Setting pipelines directory: %s.", pipelines_dir)

    pipeline = dlt.pipeline(
        pipeline_name="message_broker",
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

    json_file_resources = message_broker_source(config)
    load_info = load_to_snowflake(pipeline, json_file_resources, config)

    logger.info("✅ JSON files loaded successfully: %s", str(load_info))

    if config.integration_test_mode:
        cleanup_pipeline(pipeline)

    return load_info
