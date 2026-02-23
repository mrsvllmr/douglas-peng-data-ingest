"""Contains the Prefect blocks for Epay connector."""

import os

from prefect_snowflake.credentials import SnowflakeCredentials
from prefect_snowflake.database import SnowflakeConnector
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

snowflake_epay_connector_dev = SnowflakeConnector(
    database="STG_DEV",
    warehouse="LOADER_DEV",
    schema_="EPAY",
    credentials=snowflake_credentials_prefect_loader_dev,
)

snowflake_epay_connector_prd = SnowflakeConnector(
    database="STG_PRD",
    warehouse="LOADER_PRD",
    schema_="EPAY",
    credentials=snowflake_credentials_prefect_loader_prd,
)

epay_remote_host = Secret(value=os.environ.get("EPAY_REMOTE_HOST"))
epay_remote_user = Secret(value=os.environ.get("EPAY_REMOTE_USER"))
epay_private_key_passphrase = Secret(
    value=os.environ.get("EPAY_PRIVATE_KEY_PASSPHRASE"),
)
epay_private_key = Secret(value=os.environ.get("EPAY_PRIVATE_KEY"))
epay_remote_host_key = Secret(value=os.environ.get("EPAY_REMOTE_HOST_KEY"))


# Register blocks based on their environment scope
if any(
    uri in PREFECT_API_URL.value()
    for uri in ["localhost", "127.0.0.1", "localhost", "prefect-dev", "prefect-stg"]
):
    snowflake_credentials_prefect_loader_dev.save(
        name="snowflake-credentials-prefect-loader",
        overwrite=True,
    )
    snowflake_epay_connector_dev.save(
        name="snowflake-epay-connector",
        overwrite=True,
    )
else:
    snowflake_credentials_prefect_loader_prd.save(
        name="snowflake-credentials-prefect-loader",
        overwrite=True,
    )
    snowflake_epay_connector_prd.save(
        name="snowflake-epay-connector",
        overwrite=True,
    )

# Register environment independent blocks
epay_remote_host.save(name="epay-remote-host", overwrite=True)
epay_remote_user.save(name="epay-remote-user", overwrite=True)
epay_private_key_passphrase.save(name="epay-private-key-passphrase", overwrite=True)
epay_private_key.save(name="epay-private-key", overwrite=True)
epay_remote_host_key.save(name="epay-remote-host-key", overwrite=True)
