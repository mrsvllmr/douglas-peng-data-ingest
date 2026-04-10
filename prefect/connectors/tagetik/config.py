"""Configuration for Tagetik connector."""

import os
from dataclasses import dataclass
from typing import Literal

import dlt
from alert import TeamsUserMentions
from prefect_snowflake.database import SnowflakeConnector
from pydantic import BaseModel, Field

from prefect import get_run_logger
from prefect.blocks.system import Secret


@dataclass
class TagetikEndpoint:
    """Configuration for an individual Tagetik datasource endpoint."""

    write_disposition: Literal["replace", "append", "merge"]
    table_code: str
    table_name: str
    merge_key: list[str] | None

    @property
    def get_tagetik_api_endpoint(self) -> str:
        """Construct the Tagetik API endpoint identifier from the table code."""
        return "Datasource_" + self.table_code + "()"

    def __post_init__(self) -> None:
        """Validate merge_key is set when write_disposition is 'merge'."""
        if self.write_disposition == "merge" and not self.merge_key:
            msg = (
                f"Table '{self.table_name}': write_disposition='merge' requires "
                f"merge_key to be set. Provide a list of column names."
            )
            raise ValueError(msg)

        if self.merge_key and self.write_disposition != "merge":
            logger = get_run_logger()
            logger.warning(
                "Table '%s': merge_key is set but write_disposition is '%s'. "
                "merge_key will be ignored. Consider using write_disposition='merge'.",
                self.table_name,
                self.write_disposition,
            )


@dataclass
class TagetikAPIConfig:
    """Configuration for Tagetik REST API connection."""

    base_url: str
    database_id: str
    tagetik_env: str
    workspace_code: str
    tagetik_tables: list[TagetikEndpoint]

    def generate_api_header(self) -> dict:
        """Generate Tagetik API headers."""
        return {
            "apiKey": Secret.load("tagetik-api-key").get(),
            "Accept-Encoding": "gzip, deflate",
        }

    def get_tagetik_api_url(self) -> str:
        """Construct the base URL for Tagetik datasource API calls."""
        return f"{self.base_url}/{self.database_id}/{self.workspace_code}/Datasource_"


@dataclass
class SnowflakeDestination:
    """Configuration for Snowflake destination connection."""

    snowflake_block: str

    def set_snowflake_credentials(self) -> None:
        """Load Snowflake credentials from Prefect block and set env variables."""
        self.snowflake_connector = SnowflakeConnector.load(
            self.snowflake_block,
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


class TagetikConfig(BaseModel):
    """Configuration for the Tagetik to Snowflake data pipeline."""

    env: Literal["DEV", "QA", "PROD"]
    pipeline_name: str = "tagetik_pipeline"
    dataset_name: str = "tagetik_data"
    tagetik_api_config: TagetikAPIConfig
    snowflake_config: SnowflakeDestination
    buffer_max_items: int = 50000
    file_max_bytes: int = 256000000
    delete_completed_jobs: bool = True
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    debug_mode: bool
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

    def model_post_init(self, context: None) -> None:  # noqa: ARG002
        """Set `dlt` configuration parameters after model initialization."""
        dlt.config["runtime.log_level"] = self.log_level
        dlt.config["data_writer.buffer_max_items"] = self.buffer_max_items
        dlt.config["data_writer.file_max_bytes"] = self.file_max_bytes
        dlt.config["load.delete_completed_jobs"] = self.delete_completed_jobs
