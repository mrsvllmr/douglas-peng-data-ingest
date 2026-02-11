"""Contains the Prefect blocks for Azure Blob connector."""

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

snowflake_solr_metrics_connector_prd = SnowflakeConnector(
    database="DATA_SUPPLY_PRD",
    schema="SEARCH",
    warehouse="LOADER_PRD",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_solr_metrics_connector_qa = SnowflakeConnector(
    database="DATA_SUPPLY_QA",
    schema="SEARCH",
    warehouse="LOADER_DEV",
    credentials=snowflake_credentials_prefect_loader_dev,
)

azure_snowflake_export_p1_sas_token = Secret(
    value=SecretStr(os.environ.get("AZURE_SNOWFLAKE_EXPORT_P1_SAS_TOKEN")),
)
azure_snowflake_export_s1_sas_token = Secret(
    value=SecretStr(os.environ.get("AZURE_SNOWFLAKE_EXPORT_S1_SAS_TOKEN")),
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
    snowflake_solr_metrics_connector_qa.save(
        name="snowflake-solr-metrics-connector-qa",
        overwrite=True,
    )
else:
    snowflake_credentials_prefect_loader_prd.save(
        name="snowflake-credentials-prefect-loader-prd",
        overwrite=True,
    )
    snowflake_solr_metrics_connector_prd.save(
        name="snowflake-solr-metrics-connector-prd",
        overwrite=True,
    )

# Register environment independent blocks
azure_snowflake_export_p1_sas_token.save(
    name="azure-snowflake-export-p1-sas-token",
    overwrite=True,
)
azure_snowflake_export_s1_sas_token.save(
    name="azure-snowflake-export-p1-sas-token",
    overwrite=True,
)
