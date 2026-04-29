"""Contains block registrations for the Meta Store Sales connector."""

import os

from models import MetaCredentialsBlock
from prefect_snowflake.credentials import SnowflakeCredentials
from prefect_snowflake.database import SnowflakeConnector
from pydantic import SecretStr
from secret_manager import decode_secret

from prefect.settings import PREFECT_API_URL

# Snowflake credentials for PRD environment
snowflake_credentials_prd = SnowflakeCredentials(
    user="PREFECT",
    private_key=decode_secret("PREFECT_SNOWFLAKE_PRIVATE_KEY"),
    private_key_passphrase=os.environ.get("PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    account="ub50861.west-europe.azure",
    role="S_STORE_SALES_META_API",
)

# Snowflake credentials for DEV environment
snowflake_credentials_dev = SnowflakeCredentials(
    user="PREFECT",
    private_key=decode_secret("PREFECT_SNOWFLAKE_PRIVATE_KEY"),
    private_key_passphrase=os.environ.get("PREFECT_SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    account="ub50861.west-europe.azure",
    role="S_STORE_SALES_META_API",
)

# Snowflake connector for PRD environment
snowflake_meta_store_sales_connector_prd = SnowflakeConnector(
    database="DATA_SUPPLY_PRD",
    warehouse="LOADER_PRD",
    schema_="ADSALES",
    credentials=snowflake_credentials_prd,
)

# Snowflake connector for DEV environment
snowflake_meta_store_sales_connector_dev = SnowflakeConnector(
    database="DATA_SUPPLY_QA",
    warehouse="LOADER_DEV",
    schema_="ADSALES",
    credentials=snowflake_credentials_dev,
)

# Meta credentials per country - Germany
meta_credentials_de = MetaCredentialsBlock(
    dataset_id=os.environ.get("META_DATASET_ID_DE", ""),
    access_token=SecretStr(os.environ.get("META_ACCESS_TOKEN_DE", "")),
)

# Meta credentials per country - Austria
meta_credentials_at = MetaCredentialsBlock(
    dataset_id=os.environ.get("META_DATASET_ID_AT", ""),
    access_token=SecretStr(os.environ.get("META_ACCESS_TOKEN_AT", "")),
)

# Meta credentials per country - Switzerland
meta_credentials_ch = MetaCredentialsBlock(
    dataset_id=os.environ.get("META_DATASET_ID_CH", ""),
    access_token=SecretStr(os.environ.get("META_ACCESS_TOKEN_CH", "")),
)

# Meta credentials per country - Netherlands
meta_credentials_nl = MetaCredentialsBlock(
    dataset_id=os.environ.get("META_DATASET_ID_NL", ""),
    access_token=SecretStr(os.environ.get("META_ACCESS_TOKEN_NL", "")),
)

# Meta credentials per country - Belgium
meta_credentials_be = MetaCredentialsBlock(
    dataset_id=os.environ.get("META_DATASET_ID_BE", ""),
    access_token=SecretStr(os.environ.get("META_ACCESS_TOKEN_BE", "")),
)

# Meta credentials per country - Hungary
meta_credentials_hu = MetaCredentialsBlock(
    dataset_id=os.environ.get("META_DATASET_ID_HU", ""),
    access_token=SecretStr(os.environ.get("META_ACCESS_TOKEN_HU", "")),
)

# Meta credentials per country - Lithuania
meta_credentials_lt = MetaCredentialsBlock(
    dataset_id=os.environ.get("META_DATASET_ID_LT", ""),
    access_token=SecretStr(os.environ.get("META_ACCESS_TOKEN_LT", "")),
)

# Register blocks for prod environment only
if all(
    uri not in PREFECT_API_URL.value()
    for uri in ["localhost", "prefect-dev", "prefect-stg"]
):
    snowflake_credentials_prd.save(
        name="snowflake-credentials-prefect-meta-store-sales-prd",
        overwrite=True,
    )
    snowflake_meta_store_sales_connector_prd.save(
        name="snowflake-meta-store-sales-connector-prd",
        overwrite=True,
    )

# Register environment independent blocks
snowflake_credentials_dev.save(
    name="snowflake-credentials-prefect-meta-store-sales-dev",
    overwrite=True,
)
snowflake_meta_store_sales_connector_dev.save(
    name="snowflake-meta-store-sales-connector-dev",
    overwrite=True,
)
meta_credentials_de.save(name="meta-credentials-de", overwrite=True)
meta_credentials_ch.save(name="meta-credentials-ch", overwrite=True)
meta_credentials_at.save(name="meta-credentials-at", overwrite=True)
meta_credentials_nl.save(name="meta-credentials-nl", overwrite=True)
meta_credentials_be.save(name="meta-credentials-be", overwrite=True)
meta_credentials_hu.save(name="meta-credentials-hu", overwrite=True)
meta_credentials_lt.save(name="meta-credentials-lt", overwrite=True)
