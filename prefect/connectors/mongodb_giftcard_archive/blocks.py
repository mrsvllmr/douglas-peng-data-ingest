"""Prefect blocks for the MongoDB Gift Card Archive connector.

This module defines and registers Prefect blocks used by the MongoDB Gift Card
Archive connector. Blocks are registered based on the current Prefect API URL so
that the correct credentials are used in each environment.

Run this script directly to register the blocks in the connected Prefect instance:

    python prefect/connectors/mongodb_giftcard_archive/blocks.py
"""

from __future__ import annotations

import os

from models import MongoDbCredentials
from prefect_snowflake.credentials import SnowflakeCredentials
from prefect_snowflake.database import SnowflakeConnector
from secret_manager import decode_secret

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

snowflake_mongodb_giftcard_archive_prd = SnowflakeConnector(
    database="STG_PRD",
    schema_="GIFTCARD_ARCHIVE",
    warehouse="LOADER_PRD",
    credentials=snowflake_credentials_prefect_loader_prd,
)

snowflake_mongodb_giftcard_archive_dev = SnowflakeConnector(
    database="STG_DEV",
    schema_="GIFTCARD_ARCHIVE",
    warehouse="LOADER_DEV",
    credentials=snowflake_credentials_prefect_loader_dev,
)

# ---------------------------------------------------------------------------
# MongoDB credentials block instance
# ---------------------------------------------------------------------------

# MongoDB Gift Card Archive uses a shared production instance for all environments.
# Both DEV and PROD read from the same credentials.
mongodb_giftcard_archive_credentials = MongoDbCredentials(
    db_username=os.environ.get("MONGODB_GIFTCARD_ARCHIVE_USERNAME"),
    db_password=os.environ.get("MONGODB_GIFTCARD_ARCHIVE_PASSWORD"),
    host=os.environ.get("MONGODB_GIFTCARD_ARCHIVE_HOST"),
    app_name=os.environ.get("MONGODB_GIFTCARD_ARCHIVE_APP_NAME"),
    database=os.environ.get("MONGODB_GIFTCARD_ARCHIVE_DATABASE"),
)

# ---------------------------------------------------------------------------
# Register blocks to Prefect instance
# ---------------------------------------------------------------------------

# Register blocks for prod environment only
if all(
    uri not in PREFECT_API_URL.value()
    for uri in ["localhost", "prefect-dev", "prefect-stg"]
):
    snowflake_credentials_prefect_loader_prd.save(
        name="snowflake-credentials-prefect-loader-prd",
        overwrite=True,
    )
    snowflake_mongodb_giftcard_archive_prd.save(
        name="snowflake-giftcard-archive-connector-prd",
        overwrite=True,
    )

# Register environment independent blocks
snowflake_credentials_prefect_loader_dev.save(
    name="snowflake-credentials-prefect-loader-dev",
    overwrite=True,
)
snowflake_mongodb_giftcard_archive_dev.save(
    name="snowflake-giftcard-archive-connector-dev",
    overwrite=True,
)
mongodb_giftcard_archive_credentials.save(
    name="mongodb-giftcard-archive-credentials-prd",
    overwrite=True,
)
