"""Prefect block definitions for the ASB Online Couponing connector.

This module defines and registers Prefect blocks used by the ASB Online Couponing
connector. Blocks are registered based on the current Prefect API URL so that the
correct credentials are used in each environment.

Run this script directly to register the blocks in the connected Prefect instance:

    python prefect/connectors/asb_online_couponing/blocks.py
"""

import os

from prefect_snowflake.credentials import SnowflakeCredentials
from prefect_snowflake.database import SnowflakeConnector
from secret_manager import decode_secret

from prefect.blocks.system import Secret
from prefect.settings import PREFECT_API_URL

# ---------------------------------------------------------------------------
# Snowflake credentials
# ---------------------------------------------------------------------------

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

# ---------------------------------------------------------------------------
# Snowflake connectors
# ---------------------------------------------------------------------------

snowflake_asb_online_couponing_connector_prd = SnowflakeConnector(
    database="STG_PRD",
    schema_="ASB_ONLINE_COUPONING",
    warehouse="LOADER_PRD",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_asb_online_couponing_connector_dev = SnowflakeConnector(
    database="STG_DEV",
    schema_="ASB_ONLINE_COUPONING",
    warehouse="LOADER_DEV",
    credentials=snowflake_credentials_prefect_loader_dev,
)

# ---------------------------------------------------------------------------
# Azure Service Bus connection strings keyed by Prefect block name.
# Using literal os.environ.get() calls so deploy_blocks.py can detect and
# pre-load these secrets from Secret Manager via static source analysis.
# ---------------------------------------------------------------------------

DEV_STG_ASB_CONNECTIONS: dict[str, str] = {
    "asb-oc-coupon-personalization-dev": os.environ.get(
        "ASB_OC_COUPON_PERSONALIZATION_DEV",
        "",
    ),
    "asb-oc-coupon-personalization-stg": os.environ.get(
        "ASB_OC_COUPON_PERSONALIZATION_STG",
        "",
    ),
    "asb-oc-datalake-coupon-dev": os.environ.get("ASB_OC_DATALAKE_COUPON_DEV", ""),
    "asb-oc-datalake-coupon-stg": os.environ.get("ASB_OC_DATALAKE_COUPON_STG", ""),
    "asb-oc-datalake-promotion-dev": os.environ.get(
        "ASB_OC_DATALAKE_PROMOTION_DEV",
        "",
    ),
    "asb-oc-datalake-promotion-stg": os.environ.get(
        "ASB_OC_DATALAKE_PROMOTION_STG",
        "",
    ),
    "asb-oc-datalake-transaction-dev": os.environ.get(
        "ASB_OC_DATALAKE_TRANSACTION_DEV",
        "",
    ),
    "asb-oc-datalake-transaction-stg": os.environ.get(
        "ASB_OC_DATALAKE_TRANSACTION_STG",
        "",
    ),
}

PRD_ASB_CONNECTIONS: dict[str, str] = {
    "asb-oc-coupon-personalization-prd": os.environ.get(
        "ASB_OC_COUPON_PERSONALIZATION_PRD",
        "",
    ),
    "asb-oc-datalake-coupon-prd": os.environ.get("ASB_OC_DATALAKE_COUPON_PRD", ""),
    "asb-oc-datalake-promotion-prd": os.environ.get(
        "ASB_OC_DATALAKE_PROMOTION_PRD",
        "",
    ),
    "asb-oc-datalake-transaction-prd": os.environ.get(
        "ASB_OC_DATALAKE_TRANSACTION_PRD",
        "",
    ),
}

# ---------------------------------------------------------------------------
# Register blocks based on the active Prefect environment
# ---------------------------------------------------------------------------

if any(
    uri in PREFECT_API_URL.value()
    for uri in ["localhost", "prefect-dev", "prefect-stg"]
):
    # Development / staging Prefect instance
    snowflake_credentials_prefect_loader_dev.save(
        name="snowflake-credentials-prefect-loader-dev",
        overwrite=True,
    )
    snowflake_asb_online_couponing_connector_dev.save(
        name="snowflake-asb-online-couponing-connector-dev",
        overwrite=True,
    )

    # Register DEV and STG Service Bus connection strings
    for block_name, conn_str in DEV_STG_ASB_CONNECTIONS.items():
        Secret(value=conn_str).save(
            name=block_name,
            overwrite=True,
        )
else:
    # Production Prefect instance
    snowflake_credentials_prefect_loader_prd.save(
        name="snowflake-credentials-prefect-loader-prd",
        overwrite=True,
    )
    snowflake_asb_online_couponing_connector_prd.save(
        name="snowflake-asb-online-couponing-connector-prd",
        overwrite=True,
    )

    # Register PRD Service Bus connection strings
    for block_name, conn_str in PRD_ASB_CONNECTIONS.items():
        Secret(value=conn_str).save(
            name=block_name,
            overwrite=True,
        )
