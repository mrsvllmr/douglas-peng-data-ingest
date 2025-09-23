"""Entrypoint for the Adobe Analytics DLT connector."""

import datetime

from config import AdobeAnalyticsConfig, GcsBucketSource, SnowflakeDestination
from main import copy_adobe_analytics_datafeeds_to_snowflake

if __name__ == "__main__":
    copy_adobe_analytics_datafeeds_to_snowflake.serve(
        name="copy_adobe_analytics_datafeeds_to_snowflake",
        parameters={
            "config": AdobeAnalyticsConfig(
                env="DEV",
                dataset_name="adobe_analytics_dlt",
                tenant_id=None,
                refresh_mode="drop_resources",
                dev_mode=True,
                process_device_class=True,
                gcs_config=GcsBucketSource(
                    bucket_name="bkt-dgl-p-assets-datahub",
                    file_path="adobe_analytics/PROD",
                    file_glob="AT_-_Device_Classes.zip",
                    initial_value=datetime.datetime(
                        2025,
                        8,
                        6,
                        0,
                        0,
                        0,
                        tzinfo=datetime.UTC,
                    ),
                    service_account_block_name="gcs-adobe-analytics-connector-prd",
                ),
                snowflake_config=SnowflakeDestination(
                    snowflake_block_name="snowflake-adobe-analytics-dlt-connector-dev",
                    schema_contract={
                        "tables": "evolve",
                        "columns": "freeze",
                        "data_type": "freeze",
                    },
                    write_disposition="append",
                ),
            ),
        },
    )
