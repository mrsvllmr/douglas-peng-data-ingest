"""Configure Adobe Analytics DLT connector.

This module provides configuration classes for the Adobe Analytics DLT connector.
It defines the structure for GCS source configuration and Snowflake destination
configuration, along with helper methods to set up credentials and paths.

Example:
    Basic usage of configuration:

    ```python
    from config import AdobeAnalyticsConfig, GcsBucketSource, SnowflakeDestination

    gcs_config = GcsBucketSource(
        bucket_name="my-bucket",
        service_account_block_name="gcp-credentials",
        file_path="adobe-analytics/",
        incremental=True
    )

    snowflake_config = SnowflakeDestination(
        snowflake_block_name="snowflake-connection",
        schema_contract="upgrade",
        write_disposition="append"
    )

    config = AdobeAnalyticsConfig(
        pipeline_name="adobe-analytics-pipeline",
        dataset_name="adobe_analytics",
        tenant_id="tenant1",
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

from prefect import get_run_logger


@dataclass
class GcsBucketSource:
    """Configuration for the Google Cloud Storage source.

    This class defines the configuration parameters needed to connect to and
    extract data from a Google Cloud Storage bucket. It includes parameters
    for authentication, file location, and incremental loading settings.

    Attributes:
        bucket_name (str): Name of the GCS bucket containing the files.
        service_account_block_name (str): Name of the Prefect GCP credentials block.
        file_path (str): Path within the bucket where files are located.
        file_glob (str, optional): Pattern to match specific files. Defaults to None.
        incremental (bool): Whether to use incremental loading. Defaults to True.
        initial_value (datetime, optional): Start date for incremental loading.
            Defaults to None.
        end_value (datetime, optional): End date for incremental loading.
            Defaults to None.

    """

    bucket_name: str
    service_account_block_name: str
    file_path: str
    file_glob: str | None = None
    incremental: bool = True
    initial_value: datetime | None = None
    end_value: datetime | None = None

    def get_file_glob_pattern(self, tenant_id: str | None = None) -> str:
        """Return the file glob pattern based on the tenant ID or a custom file glob.

        This method determines the file glob pattern to use for locating files in the
        Google Cloud Storage bucket. If a custom file glob pattern is provided, it
        takes precedence. Otherwise, the tenant ID is used to generate the pattern.
        If neither is available, a default pattern of '*' is returned.

        Args:
            tenant_id (str | None): Tenant ID to use in the glob pattern.
                Defaults to None.

        Returns:
            str: The file glob pattern to use.

        """
        logger = get_run_logger()

        if self.file_glob:
            logger.info("Using custom file glob pattern: %s", self.file_glob)
            return self.file_glob
        if tenant_id:
            logger.info("Using tenant ID in file glob pattern: %s", tenant_id)
            return f"*{tenant_id}*"
        logger.warning("Failed to determine file glob pattern. Defaulting to '*'.")
        return "*"


@dataclass
class SnowflakeDestination:
    """Configuration for the Snowflake destination.

    This class defines the configuration parameters needed to connect to and
    load data into a Snowflake database. It includes parameters for authentication,
    schema management, and data loading behavior.

    Attributes:
        snowflake_block_name (str): Name of the Prefect Snowflake credentials block.
        schema_contract (TSchemaContract): Schema evolution behavior (e.g., "evolve").
        write_disposition (TWriteDispositionConfig): How to write data
            (append/replace/merge).
        merge_key (str, optional): Key to use for merge operations. Defaults to None.
        use_vectorized_scanner (bool): Whether to use vectorized scanner for Parquet.
            Defaults to True.

    """

    snowflake_block_name: str
    schema_contract: TSchemaContract
    write_disposition: TWriteDispositionConfig
    merge_key: str | None = None
    use_vectorized_scanner: bool = True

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


class AdobeAnalyticsConfig(BaseModel):
    """Configure the Adobe Analytics DLT connector.

    This configuration class aggregates all settings required to run the Adobe Analytics
    DLT pipeline, including GCS source, Snowflake destination, and pipeline-specific
    options.

    Attributes:
        dataset_name (str): Name of the dataset in the destination database.
        env (Literal["DEV", "QA", "PROD"]): Target environment for the pipeline
            execution.
        gcs_config (GcsBucketSource): Configuration for the Google Cloud Storage
            source.
        snowflake_config (SnowflakeDestination): Configuration for the Snowflake
            destination.
        tenant_id (str | None): Optional Adobe Analytics tenant identifier.
            Defaults to None.
        process_device_class (bool): If True, process device_class files (CSV format)
            instead of lookup_files and data_files. Defaults to False.
        refresh_mode (TRefreshMode | None): Optional pipeline refresh mode.
            Defaults to None.
        dev_mode (bool): If True, run pipeline in development mode. Defaults to False.
        copy_files_to_local_dir (bool): If True, copy files to a local directory before
            processing. Defaults to False.
        sample_size (int | None): Optional sample size for data processing.
            Defaults to 5.
        max_items (int | None): Optional maximum number of items to process in
            non-production environments. Defaults to 2.
        integration_test_mode (bool): If True, enable integration test mode.
            Defaults to False.
        delete_completed_jobs (bool): If True, delete completed jobs after processing.
            Defaults to True.

    """

    dataset_name: str
    env: Literal["DEV", "QA", "PROD"]

    gcs_config: GcsBucketSource
    snowflake_config: SnowflakeDestination

    tenant_id: str | None = None
    process_device_class: bool = False
    refresh_mode: TRefreshMode | None = None
    dev_mode: bool = False
    copy_files_to_local_dir: bool = False
    sample_size: int | None = 5
    max_items: int | None = 2
    integration_test_mode: bool = False
    delete_completed_jobs: bool = True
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
        dlt.config["normalize.parquet_normalizer.add_dlt_id"] = True
        dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] = True
        dlt.config["destination.snowflake.use_vectorized_scanner"] = (
            self.snowflake_config.use_vectorized_scanner
        )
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
        return f"gs://{self.gcs_config.bucket_name}/{self.gcs_config.file_path}"

    @property
    def friendly_tenant_id(self) -> str:
        """Return the tenant_id with dots replaced by underscores.

        This property generates a (SQL-)friendly pipeline/table name by replacing
        dots in the tenant_id with underscores.

        Returns:
            str: The modified tenant_id suitable for use as a pipeline/table name prefix

        """
        if self.tenant_id:
            return self.tenant_id.replace(".", "_")
        msg = "tenant_id is not set in the configuration."
        raise ValueError(msg)

    class Config:
        """Pydantic configuration for AdobeAnalyticsConfig.

        This inner class configures Pydantic model behavior, allowing the model
        to work with arbitrary types that aren't directly supported by Pydantic's
        validation system.

        Attributes:
            arbitrary_types_allowed (bool): Allow arbitrary types in the model.

        """

        arbitrary_types_allowed = True
