"""Contains custom blocks for the Adtriba connector."""

import base64
import logging
import os

from models import S3CredentialsBlock
from prefect_snowflake.credentials import SnowflakeCredentials
from prefect_snowflake.database import SnowflakeConnector
from pydantic import SecretStr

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

snowflake_adtriba_connector_prd = SnowflakeConnector(
    database="CDW_PRD",
    warehouse="LOADER_PRD",
    schema_="ADTRIBA",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_adtriba_connector_dev = SnowflakeConnector(
    database="CDW_QA",
    warehouse="LOADER_DEV",
    schema_="ADTRIBA",
    credentials=snowflake_credentials_prefect_loader_dev,
)

adtriba_s3_credentials = S3CredentialsBlock(
    s3_key_id=os.environ.get("ADTRIBA_S3_KEY_ID"),
    s3_secret_key=SecretStr(os.environ.get("ADTRIBA_S3_SECRET_KEY")),
)


# Register blocks based on their environment scope
if any(
    uri in PREFECT_API_URL.value()
    for uri in ["localhost", "prefect-dev", "prefect-stg"]
):
    snowflake_credentials_prefect_loader_dev.save(
        name="snowflake-credentials-prefect-loader-dev",
        overwrite=True,
    )
    snowflake_adtriba_connector_dev.save(
        name="snowflake-adtriba-connector-dev",
        overwrite=True,
    )
else:
    snowflake_credentials_prefect_loader_prd.save(
        name="snowflake-credentials-prefect-loader-prd",
        overwrite=True,
    )
    snowflake_adtriba_connector_prd.save(
        name="snowflake-adtriba-connector-prd",
        overwrite=True,
    )

# Register environment independent blocks
adtriba_s3_credentials.save(name="adtriba-s3-credentials", overwrite=True)
