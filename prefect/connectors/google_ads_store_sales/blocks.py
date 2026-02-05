"""Prefect blocks for Google Ads Store Sales connector.

This module defines and registers Prefect blocks for:
- Snowflake connectors (source data and state tracking)
- Google Ads API credentials
"""

import os

from models import GoogleAdsCredentials
from prefect_snowflake.credentials import SnowflakeCredentials
from prefect_snowflake.database import SnowflakeConnector
from pydantic import SecretStr
from secret_manager import decode_secret

from prefect.settings import PREFECT_API_URL

################################################
#                                              #
#          Google Ads API Credentials          #
#                                              #
################################################

# Single unified block for all Google Ads API credentials
google_ads_credentials = GoogleAdsCredentials(
    developer_token=SecretStr(os.environ.get("GOOGLE_ADS_DEVELOPER_TOKEN", "")),
    client_id=os.environ.get("GOOGLE_ADS_CLIENT_ID", ""),
    client_secret=SecretStr(os.environ.get("GOOGLE_ADS_CLIENT_SECRET", "")),
    refresh_token=os.environ.get("GOOGLE_ADS_REFRESH_TOKEN", ""),
    login_customer_id=os.environ.get("GOOGLE_ADS_LOGIN_CUSTOMER_ID", ""),
    use_proto_plus=True,
)

################################################
#                                              #
#          SNOWFLAKE Base Credentials          #
#                                              #
################################################

snowflake_credentials_prefect_loader_prd = SnowflakeCredentials(
    user="PREFECT",
    private_key=decode_secret("PREFECT_SNOWFLAKE_PRIVATE_KEY"),
    private_key_passphrase=os.environ.get("PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    account="ub50861.west-europe.azure",
    role="S_STORE_SALES_GOOGLE_ADS_API",
)

snowflake_credentials_prefect_loader_dev = SnowflakeCredentials(
    user="PREFECT",
    private_key=decode_secret("PREFECT_SNOWFLAKE_PRIVATE_KEY"),
    private_key_passphrase=os.environ.get("PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    account="ub50861.west-europe.azure",
    role="S_STORE_SALES_GOOGLE_ADS_API",
)

################################################
#                                              #
#    SNOWFLAKE Google Ads Store Sales          #
#                                              #
################################################

# Single connector for both source data and state tracking
# The connector is reused - different schemas accessed via SQL queries
snowflake_google_ads_store_sales_connector_prd = SnowflakeConnector(
    database="DATA_SUPPLY_PRD",
    schema_="ADSALES",
    warehouse="LOADER_PRD",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_google_ads_store_sales_connector_dev = SnowflakeConnector(
    database="DATA_SUPPLY_QA",
    schema_="ADSALES",
    warehouse="LOADER_DEV",
    credentials=snowflake_credentials_prefect_loader_dev,
)

# Register blocks based on their environment scope
if any(
    uri in PREFECT_API_URL.value()
    for uri in ["localhost", "prefect-dev", "prefect-stg"]
):
    snowflake_credentials_prefect_loader_dev.save(
        name="snowflake-credentials-prefect-google-ads-store-sales-dev",
        overwrite=True,
    )
    snowflake_google_ads_store_sales_connector_dev.save(
        name="snowflake-google-ads-store-sales-connector-dev",
        overwrite=True,
    )

else:
    snowflake_credentials_prefect_loader_prd.save(
        name="snowflake-credentials-prefect-google-ads-store-sales-prd",
        overwrite=True,
    )

    snowflake_google_ads_store_sales_connector_prd.save(
        name="snowflake-google-ads-store-sales-connector-prd",
        overwrite=True,
    )

# Register environment independent blocks
google_ads_credentials.save(name="google-ads-credentials", overwrite=True)
