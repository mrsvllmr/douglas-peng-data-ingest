"""Contains the Prefect blocks for Tagetik connector."""

import base64
import logging
import os

from prefect_snowflake.credentials import SnowflakeCredentials
from prefect_snowflake.database import SnowflakeConnector
from pydantic import SecretStr

from prefect.blocks.system import Secret
from prefect.settings import PREFECT_API_URL


def decode_private_key(env_var: str) -> str | None:
    """Decode base64 encoded private key from environment variable.

    Since multi-line secrets in Azure Pipelines are not correctly resolved in
    environment variables, an encrypted private key must be encoded.

    Args:
        env_var (str): Environment variable name with base64 encrypted private key.

    Returns:
        Optional[str]: Decrypted private key.

    """
    logger = logging.getLogger(__name__)

    base64_private_key = os.environ.get(env_var)

    if base64_private_key:
        return base64.b64decode(base64_private_key).decode("utf-8")
    logger.warning("%s environment variable is not set.", env_var)
    return None


snowflake_credentials_prefect_loader_prd = SnowflakeCredentials(
    user="PREFECT",
    private_key=decode_private_key("PREFECT_SNOWFLAKE_PRIVATE_KEY"),
    private_key_passphrase=os.environ.get("PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    account="ub50861.west-europe.azure",
    role="S_PRD_PREFECT",
)

snowflake_credentials_prefect_loader_dev = SnowflakeCredentials(
    user="PREFECT",
    private_key=decode_private_key("PREFECT_SNOWFLAKE_PRIVATE_KEY"),
    private_key_passphrase=os.environ.get("PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    account="ub50861.west-europe.azure",
    role="S_DEV_PREFECT",
)

snowflake_tagetik_connector_dev = SnowflakeConnector(
    database="STG_DEV",
    warehouse="LOADER_DEV",
    schema_="TAGETIK",
    credentials=snowflake_credentials_prefect_loader_dev,
)

snowflake_tagetik_connector_prd = SnowflakeConnector(
    database="STG_PRD",
    warehouse="LOADER_PRD",
    schema_="TAGETIK",
    credentials=snowflake_credentials_prefect_loader_prd,
)

tagetik_api_key = Secret(value=SecretStr(os.environ.get("TAGETIK_API_KEY_DEV")))

tagetik_api_key = Secret(value=SecretStr(os.environ.get("TAGETIK_API_KEY_PROD")))


# Register blocks based on their environment scope
if any(
    uri in PREFECT_API_URL.value()
    for uri in ["localhost", "prefect-dev", "prefect-stg"]
):
    snowflake_credentials_prefect_loader_dev.save(
        name="snowflake-credentials-prefect-loader-dev",
        overwrite=True,
    )
    snowflake_tagetik_connector_dev.save(
        name="snowflake-tagetik-connector-dev",
        overwrite=True,
    )
    tagetik_api_key.save(name="tagetik-api-key-dev", overwrite=True)
else:
    snowflake_credentials_prefect_loader_prd.save(
        name="snowflake-credentials-prefect-loader-prd",
        overwrite=True,
    )
    snowflake_tagetik_connector_prd.save(
        name="snowflake-tagetik-connector-prd",
        overwrite=True,
    )
    tagetik_api_key.save(name="tagetik-api-key-prod", overwrite=True)

# Register environment independent blocks
