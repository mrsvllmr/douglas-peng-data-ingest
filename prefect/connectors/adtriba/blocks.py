"""Contains custom blocks for the Adtriba connector."""

import os

from models import S3CredentialsBlock
from prefect_snowflake.credentials import SnowflakeCredentials
from prefect_snowflake.database import SnowflakeConnector
from pydantic import SecretStr
from secret_manager import decode_secret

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
