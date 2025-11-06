"""Entrypoint for the Message Broker DLT connector."""

import datetime

from config import GcsBucketSource, MessageBrokerConfig, SnowflakeDestination
from main import copy_message_broker_to_snowflake

if __name__ == "__main__":
    copy_message_broker_to_snowflake.serve(
        name="copy_message_broker_to_snowflake",
        parameters={
            "config": MessageBrokerConfig(
                env="DEV",
                dataset_name="message_broker_dlt",
                messages_types=["Profiles", "Cards", "Customers"],
                message_type_table_name_mapping={
                    "PurchaseMappings": "transaction_personalization",
                },
                refresh_mode="drop_resources",
                dev_mode=False,
                gcs_config=GcsBucketSource(
                    bucket_name="bkt-dgl-p-assets-crm-snowflake-integration-prd",
                    initial_value=datetime.datetime(
                        2025,
                        9,
                        16,
                        9,
                        0,
                        0,
                        tzinfo=datetime.UTC,
                    ),
                    service_account_block_name="gcs-message-broker-connector-prd",
                ),
                snowflake_config=SnowflakeDestination(
                    snowflake_block_name="snowflake-message-broker-dlt-connector-dev",
                    schema_contract={
                        "tables": "evolve",
                        "columns": "evolve",
                        "data_type": "evolve",
                    },
                    write_disposition="append",
                ),
            ),
        },
    )
