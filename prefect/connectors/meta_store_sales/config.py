"""Configuration models for Meta Store Sales connector.

This module defines Pydantic configuration classes for:
- Meta Conversions API settings
- Snowflake data source configuration
- Snowflake state persistence configuration
- Main connector configuration

Credentials for Meta API are loaded from a custom Prefect Block (MetaCredentialsBlock)
which stores dataset_id and access_token together per country.
"""

from __future__ import annotations

from datetime import datetime  # noqa: TC003  # Pydantic requires datetime at runtime
from typing import TYPE_CHECKING

from alert import (
    TeamsUserMentions,  # noqa: TC002  # Pydantic requires TeamsUserMentions at runtime
)
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

if TYPE_CHECKING:
    from typing import Self


class MetaApiConfig(BaseModel):
    """Configuration for Meta Conversions API.

    Credentials are loaded from a custom Prefect Block (MetaCredentialsBlock)
    which stores dataset_id and access_token together per country.

    Attributes:
        credentials_block_name: Name of MetaCredentialsBlock containing dataset_id and
            access_token.
        api_batch_size: Number of events per API request (max 1000).
        api_version: Meta Graph API version.
        test_event_code: Test event code for Meta Event Manager (dev/qa only).
        max_retries: Maximum retry attempts for transient errors (default 3).

    """

    credentials_block_name: str = Field(
        ...,
        description=(
            "Name of MetaCredentialsBlock containing dataset_id and access_token"
        ),
    )
    api_batch_size: int = Field(
        default=1000,
        gt=0,
        le=1000,
        description="Number of events per API request (max 1000)",
    )
    api_version: str = Field(
        default="v25.0",
        description="Meta Graph API version",
    )
    test_event_code: str | None = Field(
        default=None,
        description="Test event code for Meta Event Manager (dev/qa only)",
    )
    max_retries: int = Field(
        default=3,
        ge=0,
        le=10,
        description="Maximum retry attempts for transient errors (rate limits, 5xx)",
    )


class SnowflakeSourceConfig(BaseModel):
    """Configuration for Snowflake data source.

    Attributes:
        connector_block_name: Name of SnowflakeConnector Prefect Block.
        database: Snowflake database name.
        schema: Snowflake schema name.
        table: Snowflake table name containing store sales data.
        query_template: SQL query template for extracting store sales.
        fetch_batch_size: Maximum number of rows to fetch per query
            (None for unlimited).

    """

    connector_block_name: str = Field(
        ...,
        description="Name of SnowflakeConnector Prefect Block",
    )
    database: str = Field(
        ...,
        description="Snowflake database name",
    )
    table_schema: str = Field(
        ...,
        description="Snowflake schema name",
    )
    table: str = Field(
        ...,
        description="Snowflake table name containing store sales data",
    )
    fetch_batch_size: int | None = Field(
        default=None,
        description="Maximum number of rows to fetch per query (None for unlimited)",
    )
    query_template: str = Field(
        default=(
            "SELECT CONVERSION_TIME, EMAIL, MOBILE_PHONE_NUMBER, "
            "FIRST_NAME, LAST_NAME, COUNTRY, CONVERSION_VALUE, "
            "CONVERSION_CURRENCY, STORE_DATA, PURCHASE_CONTENTS "
            "FROM {database}.{schema}.{table} "
            "WHERE CONVERSION_TIME > %(cursor_timestamp)s "
            "AND COUNTRY = %(country_code)s "
            "ORDER BY CONVERSION_TIME ASC "
            "LIMIT %(batch_size)s"
        ),
        description="SQL query template for extracting store sales",
    )

    @field_validator("fetch_batch_size")
    @classmethod
    def validate_fetch_batch_size(cls, v: int | None) -> int | None:
        """Ensure fetch_batch_size is positive when not None.

        Args:
            v: The fetch_batch_size value.

        Returns:
            The validated fetch_batch_size.

        Raises:
            ValueError: If fetch_batch_size is not positive.

        """
        if v is not None and v <= 0:
            msg = "fetch_batch_size must be greater than 0"
            raise ValueError(msg)
        return v


class SnowflakeStateConfig(BaseModel):
    """Configuration for Snowflake state persistence.

    Attributes:
        connector_block_name: Name of SnowflakeConnector Prefect Block for
            state storage.
        database: Snowflake database for state table.
        schema: Snowflake schema for state table.
        table: Snowflake table name for storing cursor state.

    """

    connector_block_name: str = Field(
        ...,
        description="Name of SnowflakeConnector Prefect Block for state storage",
    )
    database: str = Field(
        default="STG_DEV",
        description="Snowflake database for state table",
    )
    table_schema: str = Field(
        default="META_STORE_SALES",
        description="Snowflake schema for state table",
    )
    table: str = Field(
        default="CONNECTOR_STATE",
        description="Snowflake table name for storing cursor state",
    )


class MetaStoreConfig(BaseModel):
    """Main configuration for Meta Store Sales connector.

    All fields are supplied at instantiation time, either via Prefect deployment
    parameters (prefect.yaml) or explicit constructor arguments. Credentials for
    underlying services (Meta API, Snowflake) are resolved at runtime via Prefect
    Blocks referenced by name in the nested config objects.

    Attributes:
        country: Country code (e.g., DE, FR, NL).
        meta_api: Meta Conversions API configuration.
        snowflake_source: Snowflake source configuration.
        snowflake_state: Snowflake state persistence configuration.
        start_date: Start date for initial run (required if no cursor exists).
        last_cursor: Last processed timestamp (overrides saved state).
        dev_mode: Enable development mode (use test_event_code, limit batch sizes).

    """

    model_config = ConfigDict(extra="ignore")

    country: str = Field(
        ...,
        description="Country code (e.g., DE, FR, NL)",
    )

    meta_api: MetaApiConfig = Field(
        ...,
        description="Meta Conversions API configuration",
    )

    snowflake_source: SnowflakeSourceConfig = Field(
        ...,
        description="Snowflake source configuration",
    )

    snowflake_state: SnowflakeStateConfig = Field(
        ...,
        description="Snowflake state persistence configuration",
    )

    start_date: datetime | None = Field(
        default=None,
        description="Start date for initial run (required if no cursor exists)",
    )

    last_cursor: datetime | None = Field(
        default=None,
        description="Last processed timestamp (overrides saved state)",
    )

    dev_mode: bool = Field(
        default=False,
        description="Enable development mode (use test_event_code, limit batch sizes)",
    )
    teams_webhook_url: str = Field(
        default="",
        description=(
            "Incoming Webhook URL for Teams failure alert channel. "
            "If empty, no alert is sent."
        ),
    )
    teams_user_mentions: list[TeamsUserMentions] = Field(
        default_factory=list,
        description="List of users to mention in the failure alert.",
    )

    @model_validator(mode="after")
    def validate_start_date_or_cursor(self) -> Self:
        """Ensure either start_date or last_cursor is provided.

        Returns:
            Self: Validated instance.

        Raises:
            ValueError: If both start_date and last_cursor are None.

        """
        if self.start_date is None and self.last_cursor is None:
            msg = "Either start_date or last_cursor must be provided for initial run"
            raise ValueError(msg)
        return self
