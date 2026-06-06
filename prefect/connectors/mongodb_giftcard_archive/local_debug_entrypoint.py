"""Entrypoint for the MongoDB Gift Card Archive to Snowflake data copy process."""

from config import (
    DltPerformanceConfig,
    MongoCollectionConfig,
    MongoGiftCardArchiveConfig,
    MongoSourceConfig,
    SnowflakeDestination,
)
from main import copy_mongodb_giftcard_archive_to_snowflake


def build_local_debug_config() -> MongoGiftCardArchiveConfig:
    """Build local debug config with all available parameters explicitly shown."""
    return MongoGiftCardArchiveConfig(
        # Top-level flow orchestration config
        pipeline_name="mongodb_giftcard_archive",
        dataset_name="mongodb_giftcard_archive",
        env="DEV",
        refresh_mode=None,  # or "drop_data", "drop_sources", "drop"
        dev_mode=True,
        integration_test_mode=False,
        log_level="INFO",  # DEBUG, INFO, WARNING, ERROR, CRITICAL
        delete_completed_jobs=True,
        teams_webhook_url="",  # Set to Teams webhook URL if alerts needed
        teams_user_mentions=[],  # List of user mentions for Teams alerts
        # MongoDB source config
        mongo_config=MongoSourceConfig(
            mongodb_credentials_block="mongodb-giftcard-archive-prd",
            database="CRM_CAS_GiftCardArchive",
            collections=[
                MongoCollectionConfig(
                    collection_name="Card",
                    write_disposition="replace",  # "append", "merge", or "replace"
                    filter_=None,  # None or dict with MongoDB filter operators
                    projection=None,  # None or list of fields or dict spec
                    limit=100,  # None for unlimited or int for max documents
                    schema_contract={
                        "tables": "evolve",
                        "columns": "evolve",
                        "data_type": "evolve",
                    },
                ),
            ],
        ),
        # Snowflake destination config
        snowflake_config=SnowflakeDestination(
            snowflake_destination_block="snowflake-giftcard-archive-connector-dev",
        ),
        # dlt performance tuning (all optional, defaults shown)
        dlt_performance=DltPerformanceConfig(
            extract_workers=5,
            extract_max_parallel_items=20,
            normalize_workers=1,
            load_workers=20,
            buffer_max_items=50000,
            file_max_items=None,
            file_max_bytes=128000000,
            parquet_chunksize=1000,
            use_pyarrow=True,
            use_vectorized_scanner=True,
            chunk_size=10000,
            parallel=False,
            data_item_format="object",
        ),
    )


if __name__ == "__main__":
    # Run the flow in-process for debugging. Prefect's local `serve()` path
    # serializes the flow into a subprocess, which conflicts with dlt internals.
    copy_mongodb_giftcard_archive_to_snowflake(build_local_debug_config())
