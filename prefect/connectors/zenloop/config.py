import os  # noqa: D100

from prefect_snowflake.database import SnowflakeConnector
from pydantic import BaseModel

from prefect.blocks.system import Secret


class ZenloopConfig(BaseModel):
    """Configuration for the Zenloop API."""

    def get_zenloop_credentials(self) -> tuple[str, str]:
        """Load Zenloop API key from Prefect Secret block."""
        return Secret.load("zenloop-api-key").get()


class SnowflakeConfig:
    """Configuration for Snowflake destination."""

    def __init__(
        self,
        target_database: str,
    ) -> None:
        """Initialize Snowflake configuration."""
        self.target_database = target_database
        if self.target_database == "stg_prd":
            self.snowflake_destination_block = "snowflake-zenloop-connector-prd"
        else:
            self.snowflake_destination_block = "snowflake-zenloop-connector-dev"

    def set_snowflake_credentials(self) -> None:
        """Create a dictionary of Snowflake credentials."""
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
        os.environ[f"{prefix}_PRIVATE_KEY_PASSPHRASE"] = (
            self.snowflake_connector.credentials.private_key_passphrase.get_secret_value()
        )
        os.environ[f"{prefix}_PRIVATE_KEY"] = (
            self.snowflake_connector.credentials.private_key.get_secret_value().decode(
                "utf-8",
            )
        )

    @property
    def database(self) -> str:
        """Return the target database."""
        return self.target_database

    @property
    def schema(self) -> str:
        """Return the target schema (after credentials are loaded)."""
        return self.snowflake_connector.schema_
