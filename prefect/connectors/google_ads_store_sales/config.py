"""Configuration models for Google Ads Store Sales connector.

This module provides Pydantic configuration models for the Google Ads Store Sales
connector. It defines the structure for Snowflake source configuration, state
tracking, country-to-client mapping, and Google Ads API configuration.

Example:
    Basic usage of configuration:

    ```python
    from config import (
        GoogleAdsStoreSalesConfig,
        SourceConfig,
        GoogleAdsConfig,
        CountryClientMapping,
    )

    config = GoogleAdsStoreSalesConfig(
        env="DEV",
        source_config=SourceConfig(
            snowflake_block_name="snowflake-google-ads-store-sales-connector-dev",
        ),
        google_ads_config=GoogleAdsConfig(
            credentials_block_name="google-ads-credentials",
        ),
        country_mapping=CountryClientMapping(
            mapping={
                "DE": CountryConfig(client_id="1234567890", enabled=True),
                "FR": CountryConfig(client_id="0987654321", enabled=False),
            },
        ),
    )
    ```

"""

from __future__ import annotations

import datetime  # noqa: TC003
from typing import Literal, Self

from pydantic import BaseModel, Field, model_validator


class SnowflakeSourceConfig(BaseModel):
    """Snowflake source configuration.

    Defines connection parameters and table information for extracting
    store sales data from Snowflake.

    Attributes:
        snowflake_block_name: Name of the Prefect Snowflake credentials block.
        database: Snowflake database name containing the source data.
        schema_name: Snowflake schema name containing the source table.
        table_name: Name of the source table with store sales data.
        cursor_field: Column name used for incremental loading cursor.

    """

    snowflake_block_name: str = Field(
        ...,
        description="Prefect Snowflake block name for credentials",
    )
    database: str = Field(
        default="DATA_SUPPLY_PRD",
        description="Snowflake database name",
    )
    schema_name: str = Field(
        default="ADSALES",
        description="Snowflake schema name",
    )
    table_name: str = Field(
        default="DM_DATA_SUPPLY__ADSALES_GOOGLE_DATA",
        description="Snowflake table name",
    )
    cursor_field: str = Field(
        default="CONVERSION_TIME",
        description="Column used for incremental loading cursor",
    )
    start_date: datetime.datetime | None = Field(
        default=None,
        description=(
            "Optional start date for incremental loading. If not provided, "
            "loads all available data. Should be in ISO format (YYYY-MM-DD)."
        ),
    )
    max_rows: int | None = Field(
        default=None,
        ge=1,
        description="Maximum rows to fetch from Snowflake (None for unlimited)",
    )


class StateTrackingConfig(BaseModel):
    """State tracking configuration for incremental loading.

    Defines the Snowflake table location for persisting connector state
    between flow runs to enable incremental data loading.

    Attributes:
        database: Snowflake database for state table.
        schema_name: Snowflake schema for state table.
        table_name: Name of the state tracking table.
        connector_name: Unique identifier for this connector's state records.
            Will be dynamically set to include country_code.

    """

    database: str = Field(
        default="DATA_SUPPLY_PRD",
        description="Snowflake database for state tracking",
    )
    schema_name: str = Field(
        default="ADSALES",
        description="Snowflake schema for state tracking",
    )
    table_name: str = Field(
        default="GOOGLE_ADS_STORE_SALES_STATE",
        description="State tracking table name",
    )
    connector_name: str | None = Field(
        default=None,
        description="Unique connector identifier (set dynamically per country)",
    )


class CountryConfig(BaseModel):
    """Configuration for a single country.

    Attributes:
        country_code: ISO 3166-1 alpha-2 country code (e.g., DE, NL).
        client_id: Google Ads client ID for this country.
        account_name: Human-readable account name for this country.
        conversion_action_id: Google Ads conversion action ID for store sales.

    """

    country_code: str = Field(
        ...,
        description="ISO 3166-1 alpha-2 country code (e.g., DE, NL)",
    )
    client_id: str = Field(..., description="Google Ads client ID")
    account_name: str = Field(..., description="Human-readable account name")
    conversion_action_id: str = Field(
        ...,
        description="Google Ads conversion action ID for store sales",
    )


class GoogleAdsConfig(BaseModel):
    """Google Ads API configuration.

    Defines OAuth credentials and API behavior settings for connecting to
    the Google Ads API and uploading store sales data.

    Attributes:
        credentials_block_name: Prefect GoogleAdsCredentials block name.
        batch_size: Number of operations per AddOfflineUserDataJobOperations request.
        loyalty_fraction: Fraction of sales with customer data (0.0 to 1.0).
        transaction_upload_fraction: Fraction of identifiable sales being uploaded.
        enable_partial_failure: Enable partial failure for upload requests.
        enable_warnings: Enable warnings for upload requests.
        validate_only: Dry-run mode flag (no actual uploads when True).
        job_status_check_timeout: Max time to poll job status before timing out
            (minutes).
        job_status_check_interval: Interval between job status checks (minutes).

    """

    credentials_block_name: str = Field(
        default="google-ads-credentials",
        description="Prefect GoogleAdsCredentials block name",
    )
    batch_size: int = Field(
        default=10000,
        ge=1,
        le=100000,
        description="Batch size for AddOfflineUserDataJobOperations",
    )
    loyalty_fraction: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Fraction of overall sales we can associate with a customer",
    )
    transaction_upload_fraction: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Fraction of identifiable sales being uploaded",
    )
    enable_partial_failure: bool = Field(
        default=True,
        description=(
            "Enable partial failure for AddOfflineUserDataJobOperations requests"
        ),
    )
    enable_warnings: bool = Field(
        default=True,
        description="Enable warnings for AddOfflineUserDataJobOperations requests",
    )
    validate_only: bool = Field(
        default=False,
        description="Dry-run mode (no actual uploads)",
    )
    # Offline user data jobs may take up to 24 hours to complete, so
    # instead of waiting for the job to complete, retrieves and displays
    # the job status once and then prints the query to use to check the job
    # again later.
    job_status_check_timeout: int = Field(
        default=1440,
        ge=1,
        description="Maximum time to poll job status before timing out (minutes)",
    )
    job_status_check_interval: int = Field(
        default=1,
        ge=1,
        description="Interval between job status checks (minutes)",
    )


class GoogleAdsStoreSalesConfig(BaseModel):
    """Main connector configuration.

    Central configuration model that aggregates all sub-configurations
    for the Google Ads Store Sales connector.

    Attributes:
        env: Environment identifier (DEV, QA, PROD).
        source_config: Snowflake source configuration.
        state_config: State tracking configuration.
        country_config: Country-specific Google Ads configuration.
        google_ads_config: Google Ads API configuration.
        log_level: Logging verbosity level.
        max_rows_per_job: Maximum rows per OfflineUserDataJob.

    """

    env: Literal["DEV", "QA", "PROD"] = Field(
        ...,
        description="Environment (DEV, QA, PROD)",
    )
    source_config: SnowflakeSourceConfig = Field(
        ...,
        description="Snowflake source configuration",
    )
    state_config: StateTrackingConfig = Field(
        default_factory=StateTrackingConfig,
        description="State tracking configuration",
    )
    country_config: CountryConfig = Field(
        ...,
        description="Country-specific Google Ads configuration",
    )
    google_ads_config: GoogleAdsConfig = Field(
        ...,
        description="Google Ads API configuration",
    )
    log_level: Literal["DEBUG", "INFO", "WARNING"] = Field(
        default="INFO",
        description="Logging verbosity level",
    )
    max_rows_per_job: int = Field(
        default=1_000_000,
        ge=1,
        description="Max rows per OfflineUserDataJob",
    )

    @model_validator(mode="after")
    def set_env_defaults(self) -> Self:
        """Set environment-specific defaults.

        Automatically configures log_level based on
        the environment setting for safer development workflows.
        Also sets per-country state tracking connector name.

        Returns:
            Self with environment-specific defaults applied.

        """
        if self.env == "DEV":
            self.log_level = "DEBUG"

        # Set per-country connector name for state tracking
        if self.state_config.connector_name is None:
            self.state_config.connector_name = (
                f"google_ads_store_sales_{self.country_config.country_code.upper()}"
            )

        return self
