"""Contains the Prefect blocks for Criteo connector."""

import os

from prefect_snowflake.credentials import SnowflakeCredentials
from prefect_snowflake.database import SnowflakeConnector
from pydantic import SecretStr
from secret_manager import decode_secret

from prefect.blocks.system import Secret
from prefect.settings import PREFECT_API_URL

snowflake_credentials_prefect_loader_prd = SnowflakeCredentials(
    user="PREFECT",
    private_key=decode_secret("PREFECT_SNOWFLAKE_PRIVATE_KEY"),
    private_key_passphrase=os.environ.get("PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    account="ub50861.west-europe.azure",
    role="S_PRD_PREFECT",
)

snowflake_credentials_prefect_loader_dev = SnowflakeCredentials(
    user="PREFECT",
    private_key=decode_secret("PREFECT_SNOWFLAKE_PRIVATE_KEY"),
    private_key_passphrase=os.environ.get("PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    account="ub50861.west-europe.azure",
    role="S_DEV_PREFECT",
)

snowflake_criteo_connector_dev = SnowflakeConnector(
    database="STG_DEV",
    warehouse="LOADER_DEV",
    schema_="CRITEO",
    credentials=snowflake_credentials_prefect_loader_dev,
)

snowflake_criteo_connector_prd = SnowflakeConnector(
    database="STG_PRD",
    warehouse="LOADER_PRD",
    schema_="CRITEO",
    credentials=snowflake_credentials_prefect_loader_prd,
)

criteo_api_key = Secret(value=SecretStr(os.environ.get("CRITEO_API_KEY")))


# Register blocks based on their environment scope
if any(
    uri in PREFECT_API_URL.value()
    for uri in ["localhost", "prefect-dev", "prefect-stg"]
):
    snowflake_credentials_prefect_loader_dev.save(
        name="snowflake-credentials-prefect-loader-dev",
        overwrite=True,
    )
    snowflake_criteo_connector_dev.save(
        name="snowflake-criteo-connector-dev",
        overwrite=True,
    )

else:
    snowflake_credentials_prefect_loader_prd.save(
        name="snowflake-credentials-prefect-loader-prd",
        overwrite=True,
    )
    snowflake_criteo_connector_prd.save(
        name="snowflake-criteo-connector-prd",
        overwrite=True,
    )

# Register environment independent blocks
criteo_api_key.save(name="criteo-api-key", overwrite=True)
