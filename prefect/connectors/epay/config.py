"""Configuration models for the Epay SFTP connector.

This module defines configuration classes for the Epay SFTP → Snowflake pipeline.
All SFTP credentials are loaded from Prefect Secrets at runtime; only operational
parameters belong here.
"""

import logging
import os
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

import dlt
from alert import TeamsUserMentions
from dlt.common.pipeline import TRefreshMode
from dlt.common.schema.typing import TWriteDispositionConfig
from prefect_snowflake.database import SnowflakeConnector
from pydantic import BaseModel, Field

from prefect import get_run_logger


@dataclass
class SnowflakeDestination:
    """Configuration for the Snowflake destination connection.

    Attributes:
        snowflake_destination_block: Name of the Prefect Snowflake credentials block.

    """

    snowflake_destination_block: str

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
            self.snowflake_destination_block,
        )
        self.snowflake_connector = SnowflakeConnector.load(
            self.snowflake_destination_block,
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


class EpayConfig(BaseModel):
    """Configuration for the Epay SFTP → Snowflake pipeline.

    Attributes:
        path: Remote SFTP directory to read files from.
        port: SFTP port number.
        connect_timeout: TCP connection timeout in seconds.
        country: ISO 3166-1 alpha-2 country code (e.g. "DE", "CH"). When set,
            only files whose name contains ``_XX_`` (case-insensitive) are
            processed. ``pipeline_name`` and ``dataset_name`` are derived from
            this value when not explicitly overridden.
        pipeline_name: dlt pipeline name (also used as state key). Defaults to
            ``epay_{country.lower()}`` when ``country`` is set, else ``epay``.
        dataset_name: Snowflake schema / dlt dataset name. Defaults to
            ``epay_{country.lower()}`` when ``country`` is set, else ``epay``.
        env: Deployment environment.
        snowflake_config: Snowflake destination configuration.
        initial_value: Start of the ingest window; only files modified at or
            after this timestamp are processed on the first run (when dlt state
            is empty). Ignored on subsequent runs where persisted state takes
            over.
        end_value: Optional upper bound for file mtime. Files modified after
            this timestamp are skipped. Intended for debugging only.
        refresh_mode: Optional dlt refresh mode for full or partial reloads.
        dev_mode: Enable dlt dev mode (drops state on each run).
        integration_test_mode: Drop schema after run for clean test state.
        sample_size: Limit rows per resource in non-PROD environments.
        log_level: dlt runtime log level.
        buffer_max_items: dlt in-memory buffer size before writing to disk.
        file_max_bytes: dlt file rotation threshold in bytes.
        chunk_size: CSV rows per PyArrow RecordBatch (passed to read_csv_files).
        delete_completed_jobs: Remove dlt load job files after successful load.
        write_disposition: How to write data to Snowflake.

    """

    path: str = "/public/out"
    port: int = 22
    connect_timeout: int = 30

    country: str | None = None
    pipeline_name: str = "epay"
    dataset_name: str = "epay"
    env: Literal["DEV", "QA", "PROD"]
    snowflake_config: SnowflakeDestination

    initial_value: datetime | None = None
    end_value: datetime | None = None
    refresh_mode: TRefreshMode | None = None
    dev_mode: bool = False
    integration_test_mode: bool = False
    sample_size: int | None = None

    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    buffer_max_items: int = 50000
    file_max_bytes: int = 128_000_000
    chunk_size: int = 1000
    delete_completed_jobs: bool = True

    write_disposition: TWriteDispositionConfig = "append"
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

    @property
    def is_prod_env(self) -> bool:
        """Return True if running in production environment.

        Returns:
            bool: True if env is PROD, False otherwise.

        """
        is_prod = self.env not in ["DEV", "QA"]
        if not is_prod:
            logger = logging.getLogger(__name__)
            logger.warning(
                "Non-production environment (%s). Limiting to %s items.",
                self.env,
                self.sample_size,
            )
        return is_prod

    def model_post_init(self, context: None) -> None:  # noqa: ARG002
        """Set dlt configuration parameters after model initialization.

        Args:
            context: Unused Pydantic parameter.

        """
        if self.country:
            suffix = f"epay_{self.country.lower()}"
            if self.pipeline_name == "epay":
                object.__setattr__(self, "pipeline_name", suffix)
            if self.dataset_name == "epay":
                object.__setattr__(self, "dataset_name", suffix)

        dlt.config["runtime.log_level"] = self.log_level
        dlt.config["data_writer.buffer_max_items"] = self.buffer_max_items
        dlt.config["data_writer.file_max_bytes"] = self.file_max_bytes
        dlt.config["normalize.parquet_normalizer.add_dlt_id"] = True
        dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] = True
        dlt.config["load.delete_completed_jobs"] = self.delete_completed_jobs

    class Config:
        """Pydantic configuration allowing arbitrary types."""

        arbitrary_types_allowed = True
