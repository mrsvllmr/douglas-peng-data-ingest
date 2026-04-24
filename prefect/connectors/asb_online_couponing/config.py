"""Configuration models for Azure Service Bus Online Couponing connector.

This module defines configuration classes for the ASB Online Couponing connector,
including source configuration for Azure Service Bus and destination configuration
for Snowflake.

Example:
    Basic usage:

    ```python
    from config import ServiceBusSource, SnowflakeDestination, AsbOnlineCouponingConfig

    service_bus_config = ServiceBusSource(
        connection_string_block_name="asb-oc-datalake-coupon-dev",
        topic_name="oc-datalake-coupon",
    )

    snowflake_config = SnowflakeDestination(
        snowflake_block_name="snowflake-asb-online-couponing-connector-dev",
        schema_contract={
            "tables": "evolve",
            "columns": "evolve",
            "data_type": "evolve",
        },
        write_disposition="merge",
    )

    config = AsbOnlineCouponingConfig(
        dataset_name="asb_online_couponing",
        table_name="oc_datalake_coupon",
        env="DEV",
        service_bus_config=service_bus_config,
        snowflake_config=snowflake_config,
    )
    ```

"""

import os
from dataclasses import dataclass
from typing import Literal

import dlt
from alert import TeamsUserMentions
from dlt.common.pipeline import TRefreshMode
from dlt.common.schema.typing import TSchemaContract, TWriteDispositionConfig
from prefect_snowflake.database import SnowflakeConnector
from pydantic import BaseModel, Field

from prefect import get_run_logger


@dataclass
class ServiceBusSource:
    """Configuration for Azure Service Bus source connection.

    Specifies parameters for connecting to and receiving messages from an
    Azure Service Bus topic subscription.

    Attributes:
        connection_string_block_name: Name of the Prefect Secret block containing
            the Azure Service Bus connection string.
        topic_name: Name of the Azure Service Bus topic to consume from.
        subscription_name: Name of the topic subscription.
            Defaults to "datahub-peng-dif".
        max_message_count: Maximum number of messages to receive per batch call.
            Defaults to 10000.
        max_wait_time: Maximum time in seconds to wait for messages in each receive
            call before returning. Defaults to 30.
        prefetch_count: Number of messages to prefetch into a local buffer.
            Set to 0 to disable prefetching. Defaults to 0.
        max_lock_renewal_duration: Maximum duration in seconds that the AutoLockRenewer
            will keep renewing message locks. Increase for long-running pipeline runs.
            Defaults to 300 (5 minutes).

    """

    connection_string_block_name: str
    topic_name: str
    subscription_name: str = "datahub-peng-dif"
    max_message_count: int = 10000
    max_wait_time: int = 30
    prefetch_count: int = 0
    max_lock_renewal_duration: int = 300


@dataclass
class SnowflakeDestination:
    """Configuration for Snowflake destination connection.

    Specifies parameters needed to connect to and load data into Snowflake.
    Handles authentication, schema management, and write behavior settings.

    Attributes:
        snowflake_block_name: Name of the Prefect Snowflake credentials block.
        schema_contract: Schema evolution behavior controlling how dlt handles
            schema changes (e.g., {"tables": "evolve", "columns": "freeze"}).
        write_disposition: How to write data to Snowflake. Use "merge" for
            idempotent upserts based on the merge key.

    """

    snowflake_block_name: str
    schema_contract: TSchemaContract
    write_disposition: TWriteDispositionConfig

    def set_snowflake_credentials(self) -> None:
        """Create a dictionary of Snowflake credentials and set environment variables.

        Loads Snowflake credentials from the Prefect block and sets appropriate
        environment variables required by dlt to connect to Snowflake.

        Args:
            None

        Returns:
            None

        """
        logger = get_run_logger()
        logger.info(
            "Loading Snowflake credentials from Prefect block: %s",
            self.snowflake_block_name,
        )
        self.snowflake_connector = SnowflakeConnector.load(
            self.snowflake_block_name,
        )
        prefix = "DESTINATION__SNOWFLAKE__CREDENTIALS_"
        os.environ[f"{prefix}_HOST"] = self.snowflake_connector.credentials.account
        os.environ[f"{prefix}_DATABASE"] = self.snowflake_connector.database
        os.environ[f"{prefix}_SCHEMA"] = self.snowflake_connector.schema_
        os.environ[f"{prefix}_USERNAME"] = self.snowflake_connector.credentials.user
        os.environ[f"{prefix}_ROLE"] = self.snowflake_connector.credentials.role
        os.environ[f"{prefix}_WAREHOUSE"] = self.snowflake_connector.warehouse

        auth = self.snowflake_connector.credentials.authenticator
        logger.info("Using Snowflake authenticator: %s", auth)

        if auth == "externalbrowser":
            os.environ[f"{prefix}_AUTHENTICATOR"] = auth
        elif auth == "snowflake":
            os.environ[f"{prefix}_PRIVATE_KEY_PASSPHRASE"] = (
                self.snowflake_connector.credentials.private_key_passphrase.get_secret_value()
            )
            os.environ[f"{prefix}_PRIVATE_KEY"] = (
                self.snowflake_connector.credentials.private_key.get_secret_value().decode(
                    "utf-8",
                )
            )
        else:
            logger.error("Unsupported Snowflake authenticator: %s", auth)
            err_msg = (
                f"Unsupported Snowflake authenticator: {auth!r}. "
                "Expected 'snowflake' or 'externalbrowser'."
            )
            raise ValueError(err_msg)


class AsbOnlineCouponingConfig(BaseModel):
    """Configuration for the Azure Service Bus Online Couponing connector.

    Serves as the main configuration container combining source and destination
    settings along with pipeline behaviour options. Controls message extraction
    from Azure Service Bus and loading to Snowflake.

    Attributes:
        dataset_name: Name of the dlt dataset (Snowflake schema). Should be
            "asb_online_couponing" for all deployments.
        table_name: Name of the target Snowflake table within the dataset.
            Use the topic name in snake_case (e.g. "oc_datalake_coupon").
        env: Execution environment. Controls dlt log level and pipeline behaviour.
        service_bus_config: Azure Service Bus source configuration.
        snowflake_config: Snowflake destination configuration.
        refresh_mode: Optional dlt pipeline refresh strategy. Use to re-process
            already loaded data (e.g. "drop_resources" for a full reload).
        dev_mode: When True, dlt resets the pipeline schema and state between
            runs and uses a unique pipeline name to avoid state conflicts.
        integration_test_mode: When True, the pipeline drops all created Snowflake
            objects after the run completes. Used exclusively in CI integration tests.
        max_messages: Optional upper bound on the number of messages to receive per
            flow run. When None (default) the connector drains the subscription fully.
            Set a value for integration tests or development to limit processing time.
        complete_messages_after_load: Whether to permanently complete messages
            (and dead-letter invalid JSON) after a successful Snowflake load.
            Defaults to True when env is "PROD", False otherwise.
            Set explicitly to override the environment-based default.
        truncate_staging_dataset: Whether to truncate the staging dataset. dlt does not
            truncate tables in the staging dataset at the end of the load. Data that is
            left after contains all the extracted data and may be useful for debugging.
            Defaults to False to preserve this data.
        loader_file_format: File format for staging data to Snowflake via dlt.
            **Must be "jsonl" to preserve nested `payload` as queryable VARIANT
            objects.** When using Parquet or CSV, dlt converts JSON columns to
            escaped string literals, making semi-structured queries impossible.
            Defaults to "jsonl". Override only if you have specific performance
            or compatibility requirements.

    """

    dataset_name: str
    table_name: str
    env: Literal["DEV", "QA", "PROD"]
    service_bus_config: ServiceBusSource
    snowflake_config: SnowflakeDestination

    refresh_mode: TRefreshMode | None = None
    dev_mode: bool = False
    integration_test_mode: bool = False
    max_messages: int | None = None
    complete_messages_after_load: bool | None = None
    loader_file_format: str = "jsonl"
    truncate_staging_dataset: bool = False
    teams_webhook_url: str = Field(
        default="",
        description=(
            "Incoming Webhook URL for Teams failure alert channel. "
            "If empty, no alert is sent."
        ),
    )
    teams_user_mentions: list[TeamsUserMentions] = Field(
        default_factory=list,
        description="List of users to mention in the failure alert.",
    )

    def model_post_init(self, _: dict | None = None) -> None:
        """Configure dlt settings after model initialisation.

        Sets dlt runtime configuration based on execution environment and
        pipeline settings. Called automatically by Pydantic after __init__.

        Args:
            _: Unused Pydantic context parameter.

        """
        log_level = "DEBUG" if self.dev_mode else "INFO"
        dlt.config["runtime.log_level"] = log_level
        if self.complete_messages_after_load is None:
            self.complete_messages_after_load = self.env == "PROD"
        dlt.config["data_writer.buffer_max_items"] = 50_000
        dlt.config["data_writer.file_max_bytes"] = 128_000_000  # 128 MB
        dlt.config["load.truncate_staging_dataset"] = self.truncate_staging_dataset

    class Config:  # noqa: D106
        arbitrary_types_allowed = True
