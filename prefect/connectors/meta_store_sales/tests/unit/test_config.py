"""Unit tests for Meta Store Sales configuration models."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from config import (
    MetaApiConfig,
    MetaStoreConfig,
    SnowflakeSourceConfig,
    SnowflakeStateConfig,
)
from pydantic import ValidationError


@pytest.mark.unit
class TestMetaApiConfig:
    """Test MetaApiConfig model."""

    def test_valid_meta_api_config(self) -> None:
        """Test creating MetaApiConfig with valid credentials_block_name."""
        config = MetaApiConfig(credentials_block_name="meta-credentials-de")

        assert config.credentials_block_name == "meta-credentials-de"
        assert config.api_batch_size == 1000
        assert config.api_version == "v25.0"
        assert config.test_event_code is None
        assert config.max_retries == 3

    def test_meta_api_config_api_batch_size_default(self) -> None:
        """Test MetaApiConfig api_batch_size defaults to 1000."""
        config = MetaApiConfig(credentials_block_name="meta-creds")

        assert config.api_batch_size == 1000

    def test_meta_api_config_api_version_default(self) -> None:
        """Test MetaApiConfig api_version defaults to v25.0."""
        config = MetaApiConfig(credentials_block_name="meta-creds")

        assert config.api_version == "v25.0"

    def test_meta_api_config_test_event_code_default(self) -> None:
        """Test MetaApiConfig test_event_code defaults to None."""
        config = MetaApiConfig(credentials_block_name="meta-creds")

        assert config.test_event_code is None

    def test_meta_api_config_custom_values(self) -> None:
        """Test MetaApiConfig with custom values."""
        config = MetaApiConfig(
            credentials_block_name="meta-creds",
            api_batch_size=500,
            api_version="v22.0",
            test_event_code="TEST12345",
            max_retries=5,
        )

        assert config.credentials_block_name == "meta-creds"
        assert config.api_batch_size == 500
        assert config.api_version == "v22.0"
        assert config.test_event_code == "TEST12345"
        assert config.max_retries == 5

    def test_meta_api_config_api_batch_size_validation(self) -> None:
        """Test MetaApiConfig api_batch_size validation (max 1000)."""
        with pytest.raises(ValidationError, match="less than or equal to 1000"):
            MetaApiConfig(
                credentials_block_name="meta-creds",
                api_batch_size=1001,
            )

    def test_meta_api_config_api_batch_size_positive(self) -> None:
        """Test MetaApiConfig api_batch_size must be positive."""
        with pytest.raises(ValidationError, match="greater than 0"):
            MetaApiConfig(
                credentials_block_name="meta-creds",
                api_batch_size=0,
            )


@pytest.mark.unit
class TestSnowflakeSourceConfig:
    """Test SnowflakeSourceConfig model."""

    def test_valid_snowflake_source_config(self) -> None:
        """Test creating SnowflakeSourceConfig with all required fields."""
        config = SnowflakeSourceConfig(
            connector_block_name="snowflake-connector",
            database="STG_DEV",
            table_schema="META_STORE_SALES",
            table="OFFLINE_CONVERSIONS",
        )

        assert config.connector_block_name == "snowflake-connector"
        assert config.database == "STG_DEV"
        assert config.table_schema == "META_STORE_SALES"
        assert config.table == "OFFLINE_CONVERSIONS"
        assert config.fetch_batch_size is None
        assert "SELECT CONVERSION_TIME" in config.query_template
        assert "{database}" in config.query_template
        assert "{schema}" in config.query_template
        assert "{table}" in config.query_template

    def test_snowflake_source_config_query_template(self) -> None:
        """Test SnowflakeSourceConfig query template formatting."""
        config = SnowflakeSourceConfig(
            connector_block_name="snowflake-connector",
            database="STG_DEV",
            table_schema="META_STORE_SALES",
            table="OFFLINE_CONVERSIONS",
        )

        formatted_query = config.query_template.format(
            database=config.database,
            schema=config.table_schema,
            table=config.table,
        )

        assert "FROM STG_DEV.META_STORE_SALES.OFFLINE_CONVERSIONS" in formatted_query
        assert "WHERE CONVERSION_TIME > %(cursor_timestamp)s" in formatted_query
        assert "AND COUNTRY = %(country_code)s" in formatted_query
        assert "ORDER BY CONVERSION_TIME ASC" in formatted_query
        assert "LIMIT %(batch_size)s" in formatted_query

    def test_snowflake_source_config_custom_query_template(self) -> None:
        """Test SnowflakeSourceConfig with custom query template."""
        custom_query = (
            "SELECT * FROM {database}.{schema}.{table} WHERE CUSTOM_CONDITION"
        )

        config = SnowflakeSourceConfig(
            connector_block_name="snowflake-connector",
            database="STG_DEV",
            table_schema="META_STORE_SALES",
            table="OFFLINE_CONVERSIONS",
            query_template=custom_query,
        )

        assert config.query_template == custom_query

    def test_snowflake_source_config_custom_fetch_batch_size(self) -> None:
        """Test SnowflakeSourceConfig with custom fetch_batch_size."""
        config = SnowflakeSourceConfig(
            connector_block_name="snowflake-connector",
            database="STG_DEV",
            table_schema="META_STORE_SALES",
            table="OFFLINE_CONVERSIONS",
            fetch_batch_size=5000,
        )

        assert config.fetch_batch_size == 5000

    def test_snowflake_source_config_fetch_batch_size_positive(self) -> None:
        """Test SnowflakeSourceConfig fetch_batch_size must be positive."""
        with pytest.raises(
            ValidationError,
            match="fetch_batch_size must be greater than 0",
        ):
            SnowflakeSourceConfig(
                connector_block_name="snowflake-connector",
                database="STG_DEV",
                table_schema="META_STORE_SALES",
                table="OFFLINE_CONVERSIONS",
                fetch_batch_size=0,
            )

    def test_snowflake_source_config_fetch_batch_size_none(self) -> None:
        """Test SnowflakeSourceConfig with None fetch_batch_size (no limit)."""
        config = SnowflakeSourceConfig(
            connector_block_name="snowflake-connector",
            database="STG_DEV",
            table_schema="META_STORE_SALES",
            table="OFFLINE_CONVERSIONS",
            fetch_batch_size=None,
        )

        assert config.fetch_batch_size is None


@pytest.mark.unit
class TestSnowflakeStateConfig:
    """Test SnowflakeStateConfig model."""

    def test_valid_snowflake_state_config(self) -> None:
        """Test creating SnowflakeStateConfig with all required fields."""
        config = SnowflakeStateConfig(
            connector_block_name="snowflake-state-connector",
            database="STG_PRD",
            table_schema="CONNECTOR_STATE",
            table="META_STORE_SALES_STATE",
        )

        assert config.connector_block_name == "snowflake-state-connector"
        assert config.database == "STG_PRD"
        assert config.table_schema == "CONNECTOR_STATE"
        assert config.table == "META_STORE_SALES_STATE"

    def test_snowflake_state_config_defaults(self) -> None:
        """Test SnowflakeStateConfig default values."""
        config = SnowflakeStateConfig(
            connector_block_name="snowflake-state-connector",
        )

        assert config.connector_block_name == "snowflake-state-connector"
        assert config.database == "STG_DEV"
        assert config.table_schema == "META_STORE_SALES"
        assert config.table == "CONNECTOR_STATE"


@pytest.mark.unit
class TestMetaStoreConfig:
    """Test MetaStoreConfig model."""

    def test_valid_meta_store_config_minimal(self) -> None:
        """Test creating MetaStoreConfig with minimal valid config and start_date."""
        config = MetaStoreConfig(
            country="DE",
            meta_api=MetaApiConfig(credentials_block_name="meta-creds-de"),
            snowflake_source=SnowflakeSourceConfig(
                connector_block_name="snowflake-source",
                database="STG_DEV",
                table_schema="META_STORE_SALES",
                table="OFFLINE_CONVERSIONS",
            ),
            snowflake_state=SnowflakeStateConfig(
                connector_block_name="snowflake-state",
            ),
            start_date=datetime(2024, 1, 1, tzinfo=UTC),
        )

        assert config.country == "DE"
        assert config.meta_api.credentials_block_name == "meta-creds-de"
        assert config.snowflake_source.connector_block_name == "snowflake-source"
        assert config.snowflake_state.connector_block_name == "snowflake-state"
        assert config.start_date == datetime(2024, 1, 1, tzinfo=UTC)
        assert config.last_cursor is None
        assert config.dev_mode is False

    def test_valid_meta_store_config_complete(self) -> None:
        """Test creating MetaStoreConfig with all optional fields."""
        config = MetaStoreConfig(
            country="FR",
            meta_api=MetaApiConfig(
                credentials_block_name="meta-creds-fr",
                api_batch_size=500,
                api_version="v22.0",
                test_event_code="TEST123",
                max_retries=5,
            ),
            snowflake_source=SnowflakeSourceConfig(
                connector_block_name="snowflake-source",
                database="STG_PRD",
                table_schema="META_STORE",
                table="CONVERSIONS",
            ),
            snowflake_state=SnowflakeStateConfig(
                connector_block_name="snowflake-state",
                database="STG_PRD",
                table_schema="STATE",
                table="CURSOR_TABLE",
            ),
            start_date=datetime(2024, 1, 1, tzinfo=UTC),
            last_cursor=datetime(2024, 6, 1, tzinfo=UTC),
            dev_mode=True,
        )

        assert config.country == "FR"
        assert config.meta_api.api_batch_size == 500
        assert config.meta_api.test_event_code == "TEST123"
        assert config.meta_api.max_retries == 5
        assert config.start_date == datetime(2024, 1, 1, tzinfo=UTC)
        assert config.last_cursor == datetime(2024, 6, 1, tzinfo=UTC)
        assert config.dev_mode is True

    def test_meta_store_config_missing_start_date_no_cursor(self) -> None:
        """Test MetaStoreConfig raises ValidationError when both are missing."""
        with pytest.raises(
            ValidationError,
            match="Either start_date or last_cursor must be provided",
        ):
            MetaStoreConfig(
                country="DE",
                meta_api=MetaApiConfig(credentials_block_name="meta-creds-de"),
                snowflake_source=SnowflakeSourceConfig(
                    connector_block_name="snowflake-source",
                    database="STG_DEV",
                    table_schema="META_STORE_SALES",
                    table="OFFLINE_CONVERSIONS",
                ),
                snowflake_state=SnowflakeStateConfig(
                    connector_block_name="snowflake-state",
                ),
            )

    def test_meta_store_config_with_cursor_no_start_date(self) -> None:
        """Test MetaStoreConfig is valid when cursor is provided without start_date."""
        config = MetaStoreConfig(
            country="NL",
            meta_api=MetaApiConfig(credentials_block_name="meta-creds-nl"),
            snowflake_source=SnowflakeSourceConfig(
                connector_block_name="snowflake-source",
                database="STG_DEV",
                table_schema="META_STORE_SALES",
                table="OFFLINE_CONVERSIONS",
            ),
            snowflake_state=SnowflakeStateConfig(
                connector_block_name="snowflake-state",
            ),
            last_cursor=datetime(2024, 5, 1, tzinfo=UTC),
        )

        assert config.country == "NL"
        assert config.start_date is None
        assert config.last_cursor == datetime(2024, 5, 1, tzinfo=UTC)

    def test_meta_store_config_dev_mode_default(self) -> None:
        """Test MetaStoreConfig dev_mode defaults to False."""
        config = MetaStoreConfig(
            country="DE",
            meta_api=MetaApiConfig(credentials_block_name="meta-creds-de"),
            snowflake_source=SnowflakeSourceConfig(
                connector_block_name="snowflake-source",
                database="STG_DEV",
                table_schema="META_STORE_SALES",
                table="OFFLINE_CONVERSIONS",
            ),
            snowflake_state=SnowflakeStateConfig(
                connector_block_name="snowflake-state",
            ),
            start_date=datetime(2024, 1, 1, tzinfo=UTC),
        )

        assert config.dev_mode is False
