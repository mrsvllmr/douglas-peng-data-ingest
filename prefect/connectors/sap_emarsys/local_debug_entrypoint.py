"""Entrypoint for the SAP Emarsys to Snowflake data copy process."""

# ruff: noqa: ERA001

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
        pipeline_name="sap_emarsys_at_dev",
        dataset_name="sap_emarsys_at_dev",
        env="DEV",
        refresh_mode=None,  # or None, "drop_data", "drop_sources"
        dev_mode=False,
        integration_test_mode=False,
        log_level="INFO",  # DEBUG, INFO, WARNING, ERROR, CRITICAL
        delete_completed_jobs=True,
        teams_webhook_url="",  # Set to Teams webhook URL if alerts needed
        teams_user_mentions=[],  # List of user mentions for Teams alerts
        # BigQuery source config
        bigquery_config=BigQueryExportSource(
            project_id="sap-od-emadglprodat",
            bigquery_source_block="sap-emarsys-at-connector-prd",
            gcs_export_bucket="client_bucket_sap-od-emadglprodat",
            bigquery_location="EU",
            schema_contract={
                "tables": "evolve",
                "columns": "freeze",
                "data_type": "freeze",
            },
            tables=[
                BigQueryExportTable(
                    table_name="automation_node_executions",
                    write_disposition="merge",  # "append", "merge", or "replace"
                    cursor_field="partitiontime",  # None for full export
                    initial_value=dt.datetime(
                        2026,
                        5,
                        10,
                        0,
                        0,
                        0,
                        tzinfo=dt.UTC,
                    ),
                    end_value=dt.datetime(
                        2026,
                        5,
                        12,
                        0,
                        0,
                        0,
                        tzinfo=dt.UTC,
                    ),  # Optional end_value for backfill runs
                    cursor_value_format="datetime",  # "datetime" or "date"
                    primary_key=None,  # None, str, or list[str] for merge mode
                    file_extension=".snappy.parquet",  # Configurable file extension
                ),
                BigQueryExportTable(
                    table_name="contact_list_mapping",
                    write_disposition="merge",  # "append", "merge", or "replace"
                    cursor_field="contact_list_execution_date",  # None for full export
                    initial_value=dt.datetime(
                        2026,
                        5,
                        18,
                        0,
                        0,
                        0,
                        tzinfo=dt.UTC,
                    ),
                    # end_value=dt.datetime(
                    #     2026,
                    #     5,
                    #     12,
                    #     0,
                    #     0,
                    #     0,
                    #     tzinfo=dt.UTC,
                    # ),  # Optional end_value for backfill runs
                    cursor_value_format="date",  # "datetime" or "date"
                    primary_key=None,  # None, str, or list[str] for merge mode
                    file_extension=".snappy.parquet",  # Configurable file extension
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
            normalize_workers=1,
            load_workers=20,
            buffer_max_items=5000,
            file_max_items=None,
            file_max_bytes=None,
            parquet_chunksize=1000,
            use_pyarrow=True,
            use_vectorized_scanner=True,
        ),
    )


if __name__ == "__main__":
    # Run the flow in-process for debugging. Prefect's local `serve()` path
    # serializes the flow into a subprocess, which conflicts with dlt internals.
    copy_sap_emarsys_to_snowflake(build_local_debug_config())
