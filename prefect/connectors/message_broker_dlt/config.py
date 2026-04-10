"""Define configuration classes for Message Broker DLT connector.

This module provides classes for configuring the Message Broker DLT connector.
It includes classes for GCS source configuration, Snowflake destination
configuration, and helper methods to set up credentials and paths.

Example:
    Basic usage of configuration:

    ```python
    from config import MessageBrokerConfig, GcsBucketSource, SnowflakeDestination

    gcs_config = GcsBucketSource(
        bucket_name="my-bucket",
        service_account_block_name="gcp-credentials",
        file_glob="*.json",
        incremental=True
    )

    snowflake_config = SnowflakeDestination(
        snowflake_block_name="snowflake-connection",
        schema_contract="upgrade",
        write_disposition="append"
    )

    config = MessageBrokerConfig(
        dataset_name="message_broker",
        env="DEV",
        messages_types=["Profiles"],
        gcs_config=gcs_config,
        snowflake_config=snowflake_config
    )
    ```

"""

import json
import os
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

import dlt
from alert import TeamsUserMentions
from dlt.common.pipeline import TRefreshMode
from dlt.common.schema.typing import TSchemaContract, TWriteDispositionConfig
from dlt.sources.credentials import GcpServiceAccountCredentials
from prefect_gcp import GcpCredentials
from prefect_snowflake.database import SnowflakeConnector
from pydantic import BaseModel, Field


@dataclass
class GcsBucketSource:
    """Define configuration for Google Cloud Storage source connection.

    Specifies parameters for connecting to and extracting data from GCS buckets.
    Handles authentication, file selection, and incremental loading settings.

    Attributes:
        bucket_name (str): Name of the GCS bucket containing the files.
        service_account_block_name (str): Name of the Prefect GCP credentials block.
        file_glob (str | None): Pattern to match specific files. Defaults to None.
        incremental (bool): Whether to use incremental loading. Defaults to True.
        initial_value (datetime | None): Starting datetime for incremental loading.
            Defaults to None.
        end_value (datetime | None): Ending datetime for incremental loading.
            Defaults to None.

    """

    bucket_name: str
    service_account_block_name: str
    file_glob: str | None = None
    incremental: bool = True
    initial_value: datetime | None = None
    end_value: datetime | None = None

    def get_file_glob_pattern(self, message_type: str) -> str:
        """Generate a file glob pattern for the specified message type.

        Creates a glob pattern to match files for the given message type,
        either using a predefined pattern or constructing one with the message type.

        Args:
            message_type (str): The message type to build the pattern for

        Returns:
            str: The file glob pattern to use for file matching

        """
        if self.file_glob:
            return self.file_glob
        return f"OUTPUT/{message_type}/**/*.json"


@dataclass
class SnowflakeDestination:
    """Define configuration for Snowflake destination connection.

    Specifies parameters needed to connect to and load data into Snowflake.
    Handles authentication, schema management, and write behavior settings.

    Attributes:
        snowflake_block_name (str): Name of the Prefect Snowflake credentials block.
        schema_contract (TSchemaContract): Schema evolution behavior (e.g., "evolve").
        write_disposition (TWriteDispositionConfig): How to write data
            (append/replace/merge).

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
        os.environ[f"{prefix}_PRIVATE_KEY_PASSPHRASE"] = (
            self.snowflake_connector.credentials.private_key_passphrase.get_secret_value()
        )
        os.environ[f"{prefix}_PRIVATE_KEY"] = (
            self.snowflake_connector.credentials.private_key.get_secret_value().decode(
                "utf-8",
            )
        )


class MessageBrokerConfig(BaseModel):
    """Define configuration for Message Broker DLT pipeline.

    Serves as the main configuration container combining source and destination
    settings along with pipeline behavior options. Controls extraction from GCS,
    loading to Snowflake, and pipeline execution parameters.

    Attributes:
        dataset_name (str): Name of the dataset in the destination.
        env (Literal["DEV", "QA", "PROD"]): Environment where the pipeline runs.
        messages_types (list[Literal]): List of message types to process.
        gcs_config (GcsBucketSource): Google Cloud Storage source configuration.
        snowflake_config (SnowflakeDestination): Snowflake destination configuration.
        refresh_mode (TRefreshMode | None): Pipeline refresh mode. Defaults to None.
        dev_mode (bool): Whether to run in development mode. Defaults to False.
        copy_files_to_local_dir (bool): Whether to copy files locally before processing.
            Defaults to False.
        integration_test_mode (bool): Whether to run in integration test mode.
            Defaults to False.
        delete_completed_jobs (bool): Whether to delete completed pipeline jobs.
            Defaults to True.
        message_type_table_name_mapping (dict[str, str]): Optional mapping of message
            types to custom table names. If a message type is not in the mapping, the
            lowercase version of the message type will be used. Defaults to empty dict.
        teams_webhook_url (str): Incoming Webhook URL for Teams failure alert channel.
            If empty, no alert is sent. Defaults to empty string.
        teams_user_mentions (list[TeamsUserMentions]): List of users to mention in the
            failure alert. Defaults to empty list.

    """

    dataset_name: str
    env: Literal["DEV", "QA", "PROD"]
    messages_types: list[
        Literal[
            "PurchaseMappings",
            "Profiles",
            "Cards",
            "Cancellations",
            "Aggregations",
            "Customers",
            "TestResults",
            "SmcInteractions",
            "SmcCampaigns",
            "Members",
        ]
    ]

    gcs_config: GcsBucketSource
    snowflake_config: SnowflakeDestination

    refresh_mode: TRefreshMode | None = None
    dev_mode: bool = False
    copy_files_to_local_dir: bool = False
    integration_test_mode: bool = False
    delete_completed_jobs: bool = True
    message_type_table_name_mapping: dict[str, str] = {}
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
        """Set dlt configuration parameters after model initialization.

        This method is automatically called after the model is initialized.
        It sets various dlt configuration parameters based on the model's attributes.

        Args:
            _ (dict, optional): Unused parameter from Pydantic. Defaults to None.

        Returns:
            None

        """
        log_level = "DEBUG" if self.dev_mode else "INFO"
        dlt.config["runtime.log_level"] = log_level
        dlt.config["data_writer.buffer_max_items"] = 50000
        dlt.config["data_writer.file_max_bytes"] = 128000000  # 128 MB
        dlt.config["load.delete_completed_jobs"] = self.delete_completed_jobs

    def get_gcs_credentials(self) -> GcpServiceAccountCredentials:
        """Get GCS credentials with service account JSON.

        This method loads the GCP credentials from a Prefect GCP credentials block
        and converts them to GcpServiceAccountCredentials for use with dlt.

        Args:
            None

        Returns:
            GcpServiceAccountCredentials: The credentials object for authenticating
                with GCS

        """
        gcp_credentials_block = GcpCredentials.load(
            self.gcs_config.service_account_block_name,
        )
        serialized_gcp_credentials = json.dumps(
            gcp_credentials_block.service_account_info.get_secret_value(),
        )
        gcp_credentials = GcpServiceAccountCredentials()
        gcp_credentials.parse_native_representation(serialized_gcp_credentials)
        return gcp_credentials

    def get_gcs_url(self) -> str:
        """Get the GCS URL with bucket and file path.

        Combines the bucket name and file path to create a fully qualified
        Google Cloud Storage URL.

        Args:
            None

        Returns:
            str: The fully qualified GCS URL

        """
        return f"gs://{self.gcs_config.bucket_name}/"

    class Config:
        """Pydantic configuration for MessageBrokerConfig.

        This inner class configures Pydantic model behavior, allowing the model
        to work with arbitrary types that aren't directly supported by Pydantic's
        validation system.

        Attributes:
            arbitrary_types_allowed (bool): Allow arbitrary types in the model.

        """

        arbitrary_types_allowed = True
