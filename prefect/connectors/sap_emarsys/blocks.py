"""Contains the Prefect blocks for SAP Emarsys connector."""

import os

from prefect_gcp import GcpCredentials
from prefect_snowflake.credentials import SnowflakeCredentials
from prefect_snowflake.database import SnowflakeConnector
from secret_manager import decode_secret

from prefect.settings import PREFECT_API_URL

SAP_EMARSYS_ENV_VAR_PREFIX = "BIGQUERY_EMARSYS"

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
    "RO",
]

# Register blocks for prod environment only
if all(
    uri not in PREFECT_API_URL.value()
    for uri in ["localhost", "prefect-dev", "prefect-stg"]
):
    snowflake_credentials_prefect_loader_prd.save(
        name="snowflake-credentials-prefect-loader-prd",
        overwrite=True,
    )
    for country in emarsys_countries:
        SnowflakeConnector(
            database="STG_PRD",
            schema_=f"{SAP_EMARSYS_ENV_VAR_PREFIX}_{country}",
            warehouse="LOADER_PRD",
            credentials=(snowflake_credentials_prefect_loader_prd),
        ).save(
            name=f"snowflake-emarsys-{country.lower()}-connector-prd",
            overwrite=True,
        )

# Register environment independent blocks
snowflake_credentials_prefect_loader_dev.save(
    name="snowflake-credentials-prefect-loader-dev",
    overwrite=True,
)
for country in emarsys_countries:
    SnowflakeConnector(
        database="STG_DEV",
        schema_=f"{SAP_EMARSYS_ENV_VAR_PREFIX}_{country}",
        warehouse="LOADER_DEV",
        credentials=(snowflake_credentials_prefect_loader_dev),
    ).save(
        name=f"snowflake-emarsys-{country.lower()}-connector-dev",
        overwrite=True,
    )
for country in emarsys_countries:
    sap_project_id = os.environ.get(
        f"{SAP_EMARSYS_ENV_VAR_PREFIX}_{country}_PROJECT_ID",
    )

    sap_emarsys_service_account_info = {
        "type": "service_account",
        "project_id": sap_project_id,
        "private_key_id": os.environ.get(
            f"{SAP_EMARSYS_ENV_VAR_PREFIX}_{country}_PRIVATE_KEY_ID",
        ),
        "private_key": decode_secret(
            f"{SAP_EMARSYS_ENV_VAR_PREFIX}_{country}_PRIVATE_KEY",
        ),
        "client_email": f"snowflake@{sap_project_id}.iam.gserviceaccount.com",
        "client_id": os.environ.get(
            f"{SAP_EMARSYS_ENV_VAR_PREFIX}_{country}_CLIENT_ID",
        ),
        "auth_uri": "https://accounts.google.com/o/oauth2/auth",
        "token_uri": "https://oauth2.googleapis.com/token",
        "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
        "client_x509_cert_url": f"https://www.googleapis.com/robot/v1/metadata/x509/snowflake%40{sap_project_id}.iam.gserviceaccount.com",
        "universe_domain": "googleapis.com",
    }

    GcpCredentials(
        service_account_info=sap_emarsys_service_account_info,
    ).save(
        name=f"sap-emarsys-{country.lower()}-connector-prd",
        overwrite=True,
    )
