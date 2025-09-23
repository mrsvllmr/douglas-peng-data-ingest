"""Setup configuration for extracting data from Tagetik and loading it to Snowflake."""

from pathlib import Path

import toml
from prefect_snowflake.database import SnowflakeConnector
from pydantic import BaseModel

from prefect.blocks.system import Secret
from prefect.logging import get_run_logger


class Config(BaseModel):
    """Configures Prefect Flow to load data from Tagetik to Snowflake."""

    base_url: str
    database_id: str
    workspace_code: str
    target_database: str
    dlt_secrets_file_path: str
    prefect_snowflake_block: str
    debug_mode: bool

    def get_tagetik_credentials(self) -> tuple[str, dict]:
        """Load Snowflake connection for target DB (e.g., 'stg_prd', 'stg_qa').

        It returns the apikey and the api url.

        Returns:
            tagetik_api_url (str): The base URL for the Tagetik API.
            tagetik_api_key (dict): The API key for the Tagetik API.

        """
        if self.target_database == "stg_prd":
            tagetik_api_key = {"apiKey": Secret.load("tagetik-api-key-prod").get()}
        else:
            tagetik_api_key = {"apiKey": Secret.load("tagetik-api-key-dev").get()}
        tagetik_api_url = (
            f"{self.base_url}/{self.database_id}/{self.workspace_code}/Datasource_"
        )
        return tagetik_api_url, tagetik_api_key

    def create_secret_toml(self) -> None:
        """Create TOML file with Snowflake credentials for dlt."""
        logger = get_run_logger()

        if self.target_database == "stg_prd":
            logger.info(
                "Target database is %s. Using the snowflake-tagetik-connector-prd prefect block.", # noqa: E501
                self.target_database,
            )
            snowflake_conn = SnowflakeConnector.load("snowflake-tagetik-connector-prd")
        else:
            logger.info(
                "Target database is %s. Using the snowflake-tagetik-connector-dev prefect block.", # noqa: E501
                self.target_database,
            )
            snowflake_conn = SnowflakeConnector.load("snowflake-tagetik-connector-dev")

        secrets = {
            "database": snowflake_conn.database,
            "username": snowflake_conn.credentials.user,
            "warehouse": snowflake_conn.warehouse,
            "role": snowflake_conn.credentials.role,
            "host": snowflake_conn.credentials.account,
            "private_key": snowflake_conn.credentials.private_key.get_secret_value().decode(), # noqa: E501
            "private_key_passphrase": snowflake_conn.credentials.private_key_passphrase.get_secret_value(), # noqa: E501
        }
        secrets_file = Path(self.dlt_secrets_file_path)

        secrets_file.parent.mkdir(parents=True, exist_ok=True)

        with secrets_file.open("w") as file:
            file.write("[destination.snowflake.credentials]")
            file.write("\n")
            toml.dump(secrets, file)

    def delete_secret_toml(self) -> None:
        """Remove the toml file."""
        Path(self.dlt_secrets_file_path).unlink()
