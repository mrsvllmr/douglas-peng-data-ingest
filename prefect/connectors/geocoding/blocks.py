"""Contains the Prefect blocks for Geocoding connector."""

import os

from prefect_snowflake.credentials import SnowflakeCredentials
from prefect_snowflake.database import SnowflakeConnector
from pydantic import SecretStr
from secret_manager import decode_secret

from prefect.blocks.system import Secret
from prefect.settings import PREFECT_API_URL

google_maps_api_key = Secret(value=SecretStr(os.environ.get("GOOGLE_MAPS_API_KEY")))


snowflake_credentials_dbt_qa = SnowflakeCredentials(
    user="PREFECT",
    private_key=decode_secret("PREFECT_SNOWFLAKE_PRIVATE_KEY"),
    private_key_passphrase=os.environ.get("PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    account="ub50861.west-europe.azure",
    role="S_QA_DBT",
)

snowflake_connector_dbt_qa = SnowflakeConnector(
    schema_="QA_ERROR",
    database="DL_QA",
    warehouse="TRANSFORMER_QA",
    credentials=snowflake_credentials_dbt_qa,
)

snowflake_credentials_dbt_prd = SnowflakeCredentials(
    user="PREFECT",
    private_key=decode_secret("PREFECT_SNOWFLAKE_PRIVATE_KEY"),
    private_key_passphrase=os.environ.get("PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    account="ub50861.west-europe.azure",
    role="S_PRD_DBT",
)

snowflake_connector_dbt_prd = SnowflakeConnector(
    schema_="PRD_ERROR",
    database="DL_PRD",
    warehouse="TRANSFORMER_PRD",
    credentials=snowflake_credentials_dbt_prd,
)

# Register blocks for prod environment only
if all(
    uri not in PREFECT_API_URL.value()
    for uri in ["localhost", "prefect-dev", "prefect-stg"]
):
    # Currently no prd only secret implemented
    snowflake_credentials_dbt_prd.save(
        name="snowflake-credentials-dbt-prd", overwrite=True,
    )
    snowflake_connector_dbt_prd.save(name="snowflake-connector-dbt-prd", overwrite=True)

# Register environment independent blocks
snowflake_credentials_dbt_qa.save(name="snowflake-credentials-dbt-qa", overwrite=True)
snowflake_connector_dbt_qa.save(name="snowflake-connector-dbt-qa", overwrite=True)
google_maps_api_key.save(name="google-maps-api-key", overwrite=True)
