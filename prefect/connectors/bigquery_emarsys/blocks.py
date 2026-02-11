"""Contains the Prefect blocks for BigQuery Emarsys connector."""

import base64
import logging
import os

from prefect_gcp import GcpCredentials
from prefect_snowflake.credentials import SnowflakeCredentials
from prefect_snowflake.database import SnowflakeConnector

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

# SNOWFLAKE
emarsys_countries = [
    "DE",
    "IT",
    "NL",
    "CH",
    "AT",
    "BE",
    "FR",
    "CZ",
    "SK",
    "PL",
    "ES",
    "LT",
    "HU",
]


# Register blocks based on their environment scope
if any(
    uri in PREFECT_API_URL.value()
    for uri in ["localhost", "prefect-dev", "prefect-stg"]
):
    snowflake_credentials_prefect_loader_dev.save(
        name="snowflake-credentials-prefect-loader-dev",
        overwrite=True,
    )
    for country in emarsys_countries:
        SnowflakeConnector(
            database="STG_DEV",
            schema_=f"BIGQUERY_EMARSYS_{country}",
            warehouse="LOADER_DEV",
            credentials=(
                snowflake_credentials_prefect_loader_dev
            ),
        ).save(
            name=f"snowflake-emarsys-{country.lower()}-connector-dev",
            overwrite=True,
        )
else:
    snowflake_credentials_prefect_loader_prd.save(
        name="snowflake-credentials-prefect-loader-prd",
        overwrite=True,
    )
    for country in emarsys_countries:
        SnowflakeConnector(
            database="STG_PRD",
            schema_=f"BIGQUERY_EMARSYS_{country}",
            warehouse="LOADER_PRD",
            credentials=(
                snowflake_credentials_prefect_loader_prd
            ),
        ).save(
            name=f"snowflake-emarsys-{country.lower()}-connector-prd",
            overwrite=True,
        )

# Register environment independent blocks
for country in emarsys_countries:
    bigquery_env_var_prefix = "BIGQUERY_EMARSYS"
    bigquery_project_id = os.environ.get(
        f"{bigquery_env_var_prefix}_{country}_PROJECT_ID",
    )

    bigquery_emarsys_service_account_info = {
        "type": "service_account",
        "project_id": bigquery_project_id,
        "private_key_id": os.environ.get(
            f"{bigquery_env_var_prefix}_{country}_PRIVATE_KEY_ID",
        ),
        "private_key": decode_private_key(
            f"{bigquery_env_var_prefix}_{country}_PRIVATE_KEY",
        ),
        "client_email": f"snowflake@{bigquery_project_id}.iam.gserviceaccount.com",
        "client_id": os.environ.get(f"{bigquery_env_var_prefix}_{country}_CLIENT_ID"),
        "auth_uri": "https://accounts.google.com/o/oauth2/auth",
        "token_uri": "https://oauth2.googleapis.com/token",
        "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
        "client_x509_cert_url": f"https://www.googleapis.com/robot/v1/metadata/x509/snowflake%40{bigquery_project_id}.iam.gserviceaccount.com",
        "universe_domain": "googleapis.com",
    }

    GcpCredentials(
        service_account_info=bigquery_emarsys_service_account_info,
    ).save(
        name=f"bigquery-emarsys-{country.lower()}-connector-prd",
        overwrite=True,
    )
