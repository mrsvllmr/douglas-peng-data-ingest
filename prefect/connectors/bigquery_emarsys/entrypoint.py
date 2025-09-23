"""Entrypoint for the BigQuery to Snowflake data copy process."""

import datetime as dt

from config import (
    BigqueryEmarsysConfig,
    BigQuerySource,
    BigQueryTable,
    SnowflakeDestination,
)
from main import copy_bigquery_emarsys_to_snowflake

if __name__ == "__main__":
    copy_bigquery_emarsys_to_snowflake.serve(
        name="copy_bigquery_emarsys_to_snowflake",
        parameters={
            "config": BigqueryEmarsysConfig(
                pipeline_name="bigquery_emarsys_at",
                dataset_name="bigquery_emarsys_at",
                env="QA",
                bigquery_config=BigQuerySource(
                    project_id="sap-od-emadglprodat",
                    tables=[
                        BigQueryTable(
                            table_name="contact_list_mapping",
                            write_disposition="append",
                            cursor_field="contact_list_execution_date",
                            initial_value=dt.datetime(
                                2025,
                                7,
                                1,
                                0,
                                0,
                                0,
                                tzinfo=dt.UTC,
                            ),
                            end_value=dt.datetime(
                                2025,
                                7,
                                30,
                                0,
                                0,
                                0,
                                tzinfo=dt.UTC,
                            ),
                            use_time_window=True,
                            time_window_size_days=10,
                            is_high_cardinality_cursor=True,
                        ),
                    ],
                    bigquery_source_block="bigquery-emarsys-at-connector-prd",
                    schema_contract={
                        "tables": "evolve",
                        "columns": "freeze",
                        "data_type": "freeze",
                    },
                ),
                snowflake_config=SnowflakeDestination(
                    snowflake_destination_block="snowflake-emarsys-connector-dev",
                ),
                refresh_mode=None,
                dev_mode=False,
                integration_test_mode=False,
                sample_size=5,
            ),
        },
    )
