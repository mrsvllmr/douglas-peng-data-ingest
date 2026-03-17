"""Entrypoint for the ASB Online Couponing connector (local development)."""

from config import AsbOnlineCouponingConfig, ServiceBusSource, SnowflakeDestination
from main import copy_asb_online_couponing_to_snowflake

if __name__ == "__main__":
    copy_asb_online_couponing_to_snowflake.serve(
        name="copy_asb_online_couponing_to_snowflake",
        parameters={
            "config": AsbOnlineCouponingConfig(
                env="DEV",
                dataset_name="asb_online_couponing",
                table_name="oc_datalake_coupon",
                dev_mode=True,
                max_messages=1,
                service_bus_config=ServiceBusSource(
                    connection_string_block_name="asb-oc-datalake-coupon-dev",
                    topic_name="oc-datalake-coupon",
                    subscription_name="datahub-peng-dif",
                ),
                snowflake_config=SnowflakeDestination(
                    snowflake_block_name="snowflake-asb-online-couponing-connector-dev",
                    schema_contract={
                        "tables": "evolve",
                        "columns": "evolve",
                        "data_type": "evolve",
                    },
                    write_disposition="merge",
                ),
            ),
        },
    )
