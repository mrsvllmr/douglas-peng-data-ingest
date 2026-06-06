"""Configuration for the MongoDB Gift Card Archive connector."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import quote_plus

import dlt
from prefect_snowflake.database import SnowflakeConnector
from pydantic import BaseModel, ConfigDict, Field

from prefect import get_run_logger

if TYPE_CHECKING:
    from alert import TeamsUserMentions
    from dlt.common.pipeline import TRefreshMode
    from dlt.common.schema.typing import TSchemaContract
else:
    TeamsUserMentions = Any
    TSchemaContract = Any
    TRefreshMode = Any


class DltPerformanceConfig(BaseModel):
    """dlt performance tuning settings for extract, normalize and load."""

    model_config = ConfigDict(extra="ignore")

    extract_workers: int = 5
    extract_max_parallel_items: int = 20
    normalize_workers: int = 1
    load_workers: int = 20
    buffer_max_items: int = 5000
    file_max_items: int | None = None
    file_max_bytes: int | None = None
    parquet_chunksize: int = 1000
    use_pyarrow: bool = True
    use_vectorized_scanner: bool = True
    chunk_size: int = 10000
    parallel: bool = False
    data_item_format: Literal["object", "arrow"] = "object"

    @property
    def read_parquet_kwargs(self) -> dict[str, int | bool]:
        """Return runtime kwargs for dlt read_parquet calls."""
        return {
            "chunksize": self.parquet_chunksize,
            "use_pyarrow": self.use_pyarrow,
        }


class MongoCollectionConfig(BaseModel):
    """Configuration for a MongoDB collection extract."""

    model_config = ConfigDict(extra="ignore")

    collection_name: str
    write_disposition: Literal["replace", "append", "merge"] = "replace"
    filter_: dict[str, Any] | None = None
    projection: list[str] | dict[str, Any] | None = None
    limit: int | None = None
    max_table_nesting: int = 0
    schema_contract: TSchemaContract = Field(
        default_factory=lambda: {
            "tables": "evolve",
            "columns": "evolve",
            "data_type": "evolve",
        },
    )


class MongoSourceConfig(BaseModel):
    """Configuration for MongoDB source connection and collections."""

    model_config = ConfigDict(extra="ignore")

    mongodb_credentials_block: str
    database: str = "CRM_CAS_GiftCardArchive"
    collections: list[MongoCollectionConfig] = Field(
        default_factory=lambda: [MongoCollectionConfig(collection_name="Card")],
    )

    def get_connection_url(self) -> str:
        """Load and return the MongoDB connection URL from the Prefect block."""
        from models import MongoDbCredentials

        logger = get_run_logger()
        logger.info(
            "Loading MongoDB credentials from Prefect block: %s",
            self.mongodb_credentials_block,
        )

        try:
            credentials_block = MongoDbCredentials.load(self.mongodb_credentials_block)
        except Exception as exc:
            msg = (
                "Unable to load MongoDB credentials block "
                f"'{self.mongodb_credentials_block}'. "
                "Ensure the block exists and is accessible."
            )
            raise ValueError(msg) from exc

        # Construct connection URL from components
        username = quote_plus(credentials_block.db_username)
        password = quote_plus(credentials_block.db_password.get_secret_value())
        return (
            f"{credentials_block.protocol}://"
            f"{username}:{password}@"
            f"{credentials_block.host}/?appName={credentials_block.app_name}"
        )


class SnowflakeDestination(BaseModel):
    """Configuration for the Snowflake destination."""

    model_config = ConfigDict(extra="ignore")

    snowflake_destination_block: str

    def set_snowflake_credentials(self) -> None:
        """Create a dictionary of Snowflake credentials."""
        logger = get_run_logger()
        logger.info(
            "Loading Snowflake credentials from Prefect block: %s",
            self.snowflake_destination_block,
        )

        snowflake_connector: Any = SnowflakeConnector.load(
            self.snowflake_destination_block,
        )
        prefix = "DESTINATION__SNOWFLAKE__CREDENTIALS_"
        os.environ[f"{prefix}_HOST"] = snowflake_connector.credentials.account
        os.environ[f"{prefix}_DATABASE"] = snowflake_connector.database
        os.environ[f"{prefix}_SCHEMA"] = snowflake_connector.schema_
        os.environ[f"{prefix}_USERNAME"] = snowflake_connector.credentials.user
        os.environ[f"{prefix}_ROLE"] = snowflake_connector.credentials.role
        os.environ[f"{prefix}_WAREHOUSE"] = snowflake_connector.warehouse

        auth = snowflake_connector.credentials.authenticator
        logger.info("Using Snowflake authenticator: %s", auth)

        if auth == "externalbrowser":
            os.environ[f"{prefix}_AUTHENTICATOR"] = auth
        elif auth == "snowflake":
            os.environ[f"{prefix}_PRIVATE_KEY_PASSPHRASE"] = (
                snowflake_connector.credentials.private_key_passphrase.get_secret_value()
            )
            os.environ[f"{prefix}_PRIVATE_KEY"] = (
                snowflake_connector.credentials.private_key.get_secret_value().decode(
                    "utf-8",
                )
            )
        else:
            error_msg = (
                "Unsupported Snowflake authenticator '%s'. Supported values are "
                "'externalbrowser' and 'snowflake'."
            )
            logger.error(error_msg, auth)
            raise ValueError(error_msg % auth)


class MongoGiftCardArchiveConfig(BaseModel):
    """Configuration for the MongoDB Gift Card Archive connector."""

    model_config = ConfigDict(extra="ignore")

    pipeline_name: str = "mongodb_giftcard_archive"
    dataset_name: str = "mongodb_giftcard_archive"
    env: Literal["DEV", "QA", "PROD"]
    mongo_config: MongoSourceConfig
    snowflake_config: SnowflakeDestination
    refresh_mode: TRefreshMode | None = None
    dev_mode: bool = False
    integration_test_mode: bool = False
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "ERROR"
    dlt_performance: DltPerformanceConfig = Field(
        default_factory=DltPerformanceConfig,
    )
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

    @property
    def is_prod_env(self) -> bool:
        """Return whether the flow runs in production mode."""
        return self.env == "PROD"

    def model_post_init(self, _: object | None = None) -> None:
        """Set dlt configuration parameters after model initialization."""
        if not self.is_prod_env:
            try:
                logger = get_run_logger()
                logger.warning("Non-production environment detected (%s).", self.env)
            except RuntimeError:
                # Accessing config in tests/local setup can happen outside a flow.
                pass

        dlt.config["extract.workers"] = self.dlt_performance.extract_workers
        dlt.config["extract.max_parallel_items"] = (
            self.dlt_performance.extract_max_parallel_items
        )
        dlt.config["normalize.workers"] = self.dlt_performance.normalize_workers
        dlt.config["load.workers"] = self.dlt_performance.load_workers
        dlt.config["data_writer.buffer_max_items"] = (
            self.dlt_performance.buffer_max_items
        )
        if self.dlt_performance.file_max_items is not None:
            dlt.config["data_writer.file_max_items"] = (
                self.dlt_performance.file_max_items
            )
        else:
            dlt.config["data_writer.file_max_items"] = None

        if self.dlt_performance.file_max_bytes is not None:
            dlt.config["data_writer.file_max_bytes"] = (
                self.dlt_performance.file_max_bytes
            )
        else:
            dlt.config["data_writer.file_max_bytes"] = None

        dlt.config["destination.snowflake.use_vectorized_scanner"] = (
            self.dlt_performance.use_vectorized_scanner
        )
        dlt.config["runtime.log_level"] = self.log_level
        dlt.config["normalize.parquet_normalizer.add_dlt_id"] = True
        dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] = True
        dlt.config["load.delete_completed_jobs"] = self.delete_completed_jobs
