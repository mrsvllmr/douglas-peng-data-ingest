"""Contains the Prefect blocks for Message Broker (dlt) connector."""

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

snowflake_message_broker_dlt_connector_prd = SnowflakeConnector(
    database="STG_PRD",
    schema_="MESSAGE_BROKER_DLT",
    warehouse="LOADER_PRD",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_message_broker_dlt_connector_dev = SnowflakeConnector(
    database="STG_DEV",
    schema_="MESSAGE_BROKER_DLT",
    warehouse="LOADER_DEV",
    credentials=snowflake_credentials_prefect_loader_dev,
)

message_broker_env_var_prefix = "GCS_MESSAGE_BROKER"
gcs_message_broker_username = os.environ.get(
    f"{message_broker_env_var_prefix}_USERNAME",
)
gcs_message_broker_project_id = os.environ.get(
    f"{message_broker_env_var_prefix}_PROJECT_ID",
)

gcs_message_broker_service_account_info = {
    "type": "service_account",
    "project_id": gcs_message_broker_project_id,
    "private_key_id": os.environ.get(
        f"{message_broker_env_var_prefix}_PRIVATE_KEY_ID",
    ),
    "private_key": decode_private_key(f"{message_broker_env_var_prefix}_PRIVATE_KEY"),
    "client_email": (
        f"{gcs_message_broker_username}@{gcs_message_broker_project_id}.iam.gserviceaccount.com"
    ),
    "client_id": os.environ.get(f"{message_broker_env_var_prefix}_CLIENT_ID"),
    "auth_uri": "https://accounts.google.com/o/oauth2/auth",
    "token_uri": "https://oauth2.googleapis.com/token",
    "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
    "client_x509_cert_url": f"https://www.googleapis.com/robot/v1/metadata/x509/snowflake%40{gcs_message_broker_project_id}.iam.gserviceaccount.com",
    "universe_domain": "googleapis.com",
}


# Register blocks based on their environment scope
if any(
    uri in PREFECT_API_URL.value()
    for uri in ["localhost", "prefect-dev", "prefect-stg"]
):
    snowflake_credentials_prefect_loader_dev.save(
        name="snowflake-credentials-prefect-loader-dev",
        overwrite=True,
    )
    snowflake_message_broker_dlt_connector_dev.save(
        name="snowflake-message-broker-dlt-connector-dev",
        overwrite=True,
    )
else:
    snowflake_credentials_prefect_loader_prd.save(
        name="snowflake-credentials-prefect-loader-prd",
        overwrite=True,
    )
    snowflake_message_broker_dlt_connector_prd.save(
        name="snowflake-message-broker-dlt-connector-prd",
        overwrite=True,
    )

# Register environment independent blocks
GcpCredentials(
    service_account_info=gcs_message_broker_service_account_info,
).save(
    name="gcs-message-broker-connector-prd",
    overwrite=True,
)
