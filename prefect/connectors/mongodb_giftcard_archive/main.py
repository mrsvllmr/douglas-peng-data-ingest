"""Extract MongoDB Gift Card Archive data and load into Snowflake."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import dlt
from alert import send_msteams_notification
from dlt.common.pipeline import LoadInfo, get_dlt_pipelines_dir
from mongodb import mongodb_collection
from utils import cleanup_pipeline

from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE
from prefect.exceptions import PrefectException

if TYPE_CHECKING:
    from config import MongoCollectionConfig, MongoGiftCardArchiveConfig
else:
    import config as connector_config

    MongoGiftCardArchiveConfig = connector_config.MongoGiftCardArchiveConfig
    MongoCollectionConfig = connector_config.MongoCollectionConfig


@task(
    name="Load-collection-to-snowflake",
    retries=2,
    retry_delay_seconds=5,
    cache_policy=NO_CACHE,
)
def load_to_snowflake(
    pipeline: dlt.Pipeline,
    source: object,
    config: MongoGiftCardArchiveConfig,
) -> LoadInfo:
    """Load a MongoDB collection source into Snowflake via a dlt pipeline."""
    if config.refresh_mode is not None:
        return pipeline.run(
            data=source,
            refresh=config.refresh_mode,
            loader_file_format="jsonl",
        )

    return pipeline.run(
        data=source,
        loader_file_format="jsonl",
    )


@task(
    name="Process-MongoDB-collection",
    task_run_name="process-{collection_config.collection_name}",
    cache_policy=NO_CACHE,
)
def process_collection(
    config: MongoGiftCardArchiveConfig,
    collection_config: MongoCollectionConfig,
) -> LoadInfo:
    """Process one MongoDB collection end-to-end into Snowflake."""
    logger = get_run_logger()
    pipeline_name = f"{config.pipeline_name}_{collection_config.collection_name}"
    pipelines_dir = str(Path(get_dlt_pipelines_dir()) / config.env)

    logger.info(
        "Creating dlt pipeline %s for collection %s in directory %s.",
        pipeline_name,
        collection_config.collection_name,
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

    logger.info("Syncing destination state for pipeline %s.", pipeline.pipeline_name)
    pipeline.sync_destination()

    connection_url = config.mongo_config.get_connection_url()

    logger.info(
        "Creating MongoDB source resource for collection %s in database %s "
        "(integration_test_mode=%s).",
        collection_config.collection_name,
        config.mongo_config.database,
        config.integration_test_mode,
    )

    source = mongodb_collection(
        connection_url=connection_url,
        database=config.mongo_config.database,
        collection=collection_config.collection_name,
        write_disposition=collection_config.write_disposition,
        chunk_size=config.dlt_performance.chunk_size,
        parallel=config.dlt_performance.parallel,
        data_item_format=config.dlt_performance.data_item_format,
        filter_=collection_config.filter_ or {},
        projection=collection_config.projection,
        limit=collection_config.limit,
        max_table_nesting=collection_config.max_table_nesting,
    )
    load_info = load_to_snowflake(pipeline, source, config)

    if config.integration_test_mode:
        logger.info("Integration test mode enabled. Cleaning up pipeline schema.")
        cleanup_pipeline(pipeline)

    return load_info


@flow(
    name="copy_mongodb_giftcard_archive_to_snowflake",
    log_prints=True,
    on_failure=[send_msteams_notification("mongodb_giftcard_archive", event="failure")],
    on_crashed=[send_msteams_notification("mongodb_giftcard_archive", event="crash")],
)
def copy_mongodb_giftcard_archive_to_snowflake(
    config: MongoGiftCardArchiveConfig,
) -> None:
    """Copy configured MongoDB collections into Snowflake."""
    logger = get_run_logger()
    config.snowflake_config.set_snowflake_credentials()

    failed_collections: list[str] = []
    succeeded_collections = 0
    total_collections = len(config.mongo_config.collections)

    for collection_config in config.mongo_config.collections:
        logger.info(
            "Starting collection processing for %s.",
            collection_config.collection_name,
        )
        try:
            load_info = process_collection(config, collection_config)
            succeeded_collections += 1
            logger.info(
                "Finished collection %s: %s",
                collection_config.collection_name,
                str(load_info),
            )
        except Exception:
            failed_collections.append(collection_config.collection_name)
            logger.exception(
                "Failed processing collection %s. Continuing with next collection.",
                collection_config.collection_name,
            )

    failed_count = len(failed_collections)
    logger.info(
        "Flow summary: total_collections=%s succeeded=%s failed=%s",
        total_collections,
        succeeded_collections,
        failed_count,
    )

    if failed_collections:
        failed_collections_str = ", ".join(failed_collections)
        error_message = (
            "Flow completed with "
            f"{failed_count} failed collection(s): {failed_collections_str}"
        )
        logger.error(error_message)
        raise PrefectException(error_message)
