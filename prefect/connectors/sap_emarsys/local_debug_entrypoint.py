"""Entrypoint for the SAP Emarsys to Snowflake data copy process."""


import datetime as dt

from config import (
    BigqueryEmarsysConfig,
    BigQueryExportSource,
    BigQueryExportTable,
    DltPerformanceConfig,
    SnowflakeDestination,
)
from main import copy_sap_emarsys_to_snowflake


def build_local_debug_config() -> BigqueryEmarsysConfig:
    """Build local debug config with all available parameters explicitly shown."""
    return BigqueryEmarsysConfig(
        # Top-level flow orchestration config
        pipeline_name="sap_emarsys_at",
        dataset_name="sap_emarsys_at",
        env="DEV",
        refresh_mode="drop_resources",  # or None, "drop_data", "drop_sources"
        dev_mode=False,
        integration_test_mode=False,
        log_level="INFO",  # DEBUG, INFO, WARNING, ERROR, CRITICAL
        delete_completed_jobs=True,
        split_incremental_loading=True,
        teams_webhook_url="",  # Set to Teams webhook URL if alerts needed
        teams_user_mentions=[],  # List of user mentions for Teams alerts
        # BigQuery source config
        bigquery_config=BigQueryExportSource(
            project_id="sap-od-emadglprodat",
            bigquery_source_block="bigquery-emarsys-at-connector-prd",
            gcs_export_bucket="client_bucket_sap-od-emadglprodat",
            bigquery_location="EU",
            schema_contract={
                "tables": "evolve",
                "columns": "freeze",
                "data_type": "freeze",
            },
            tables=[
                BigQueryExportTable(
                    table_name="client_snapshots",
                    write_disposition="merge",  # "append", "merge", or "replace"
                    cursor_field="partitiontime",  # None for full export
                    files_per_page=10,
                    split_loading_max_items=1,
                    initial_value=dt.datetime(
                        2026,
                        1,
                        1,
                        0,
                        0,
                        0,
                        tzinfo=dt.UTC,
                    ),
                ),
            ],
        ),
        # Snowflake destination config
        snowflake_config=SnowflakeDestination(
            snowflake_destination_block="snowflake-emarsys-at-connector-dev",
        ),
        # dlt performance tuning (all optional, defaults shown)
        dlt_performance=DltPerformanceConfig(
            extract_workers=5,
            extract_max_parallel_items=20,
            normalize_workers=4,
            load_workers=20,
            buffer_max_items=50000,
            file_max_items=None,
            file_max_bytes=128000000,
            parquet_chunksize=10000,
            use_pyarrow=True,
            use_vectorized_scanner=True,
        ),
    )


if __name__ == "__main__":
    # Run the flow in-process for debugging. Prefect's local `serve()` path
    # serializes the flow into a subprocess, which conflicts with dlt internals.
    copy_sap_emarsys_to_snowflake(build_local_debug_config())
