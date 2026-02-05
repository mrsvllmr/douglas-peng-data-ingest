"""Unit tests for Google Ads Store Sales config models."""

import datetime

import pytest
from config import (
    CountryConfig,
    GoogleAdsConfig,
    GoogleAdsStoreSalesConfig,
    SnowflakeSourceConfig,
    StateTrackingConfig,
)
from pydantic import ValidationError


@pytest.mark.unit
class TestSnowflakeSourceConfig:
    """Tests for SnowflakeSourceConfig model."""

    def test_required_snowflake_block_name(self) -> None:
        config = SnowflakeSourceConfig(snowflake_block_name="my-block")
        assert config.snowflake_block_name == "my-block"

    def test_missing_required_field_raises(self) -> None:
        with pytest.raises(ValidationError):
            SnowflakeSourceConfig()  # type: ignore[call-arg]

    def test_default_database(self) -> None:
        config = SnowflakeSourceConfig(snowflake_block_name="my-block")
        assert config.database == "DATA_SUPPLY_PRD"

    def test_default_schema_name(self) -> None:
        config = SnowflakeSourceConfig(snowflake_block_name="my-block")
        assert config.schema_name == "ADSALES"

    def test_default_table_name(self) -> None:
        config = SnowflakeSourceConfig(snowflake_block_name="my-block")
        assert config.table_name == "DM_DATA_SUPPLY__ADSALES_GOOGLE_DATA"

    def test_default_cursor_field(self) -> None:
        config = SnowflakeSourceConfig(snowflake_block_name="my-block")
        assert config.cursor_field == "CONVERSION_TIME"

    def test_optional_start_date_is_none_by_default(self) -> None:
        config = SnowflakeSourceConfig(snowflake_block_name="my-block")
        assert config.start_date is None

    def test_optional_max_rows_is_none_by_default(self) -> None:
        config = SnowflakeSourceConfig(snowflake_block_name="my-block")
        assert config.max_rows is None

    def test_max_rows_can_be_set(self) -> None:
        config = SnowflakeSourceConfig(snowflake_block_name="my-block", max_rows=100)
        assert config.max_rows == 100

    def test_start_date_can_be_set(self) -> None:
        start = datetime.datetime(2025, 1, 1, tzinfo=datetime.UTC)
        config = SnowflakeSourceConfig(
            snowflake_block_name="my-block",
            start_date=start,
        )
        assert config.start_date == start


@pytest.mark.unit
class TestStateTrackingConfig:
    """Tests for StateTrackingConfig model."""

    def test_default_database(self) -> None:
        config = StateTrackingConfig()
        assert config.database == "DATA_SUPPLY_PRD"

    def test_default_schema_name(self) -> None:
        config = StateTrackingConfig()
        assert config.schema_name == "ADSALES"

    def test_default_table_name(self) -> None:
        config = StateTrackingConfig()
        assert config.table_name == "GOOGLE_ADS_STORE_SALES_STATE"

    def test_default_connector_name_is_none(self) -> None:
        config = StateTrackingConfig()
        assert config.connector_name is None

    def test_connector_name_can_be_set(self) -> None:
        config = StateTrackingConfig(connector_name="my-connector")
        assert config.connector_name == "my-connector"


@pytest.mark.unit
class TestCountryConfig:
    """Tests for CountryConfig model."""

    def test_all_required_fields(self) -> None:
        config = CountryConfig(
            country_code="DE",
            client_id="123456789",
            account_name="Douglas DE",
            conversion_action_id="987654321",
        )
        assert config.country_code == "DE"
        assert config.client_id == "123456789"
        assert config.account_name == "Douglas DE"
        assert config.conversion_action_id == "987654321"

    def test_missing_country_code_raises(self) -> None:
        with pytest.raises(ValidationError):
            CountryConfig(  # type: ignore[call-arg]
                client_id="123456789",
                account_name="Douglas DE",
                conversion_action_id="987654321",
            )

    def test_missing_client_id_raises(self) -> None:
        with pytest.raises(ValidationError):
            CountryConfig(  # type: ignore[call-arg]
                country_code="DE",
                account_name="Douglas DE",
                conversion_action_id="987654321",
            )

    def test_missing_account_name_raises(self) -> None:
        with pytest.raises(ValidationError):
            CountryConfig(  # type: ignore[call-arg]
                country_code="DE",
                client_id="123456789",
                conversion_action_id="987654321",
            )


@pytest.mark.unit
class TestGoogleAdsConfig:
    """Tests for GoogleAdsConfig model."""

    def test_default_credentials_block_name(self) -> None:
        config = GoogleAdsConfig()
        assert config.credentials_block_name == "google-ads-credentials"

    def test_default_loyalty_fraction(self) -> None:
        config = GoogleAdsConfig()
        assert config.loyalty_fraction == 1.0

    def test_default_transaction_upload_fraction(self) -> None:
        config = GoogleAdsConfig()
        assert config.transaction_upload_fraction == 1.0

    def test_default_batch_size(self) -> None:
        config = GoogleAdsConfig()
        assert config.batch_size == 10000

    def test_default_enable_partial_failure_is_true(self) -> None:
        config = GoogleAdsConfig()
        assert config.enable_partial_failure is True

    def test_default_validate_only_is_false(self) -> None:
        config = GoogleAdsConfig()
        assert config.validate_only is False

    def test_validate_only_can_be_set_true(self) -> None:
        config = GoogleAdsConfig(validate_only=True)
        assert config.validate_only is True

    def test_custom_batch_size(self) -> None:
        config = GoogleAdsConfig(batch_size=500)
        assert config.batch_size == 500


@pytest.mark.unit
class TestGoogleAdsStoreSalesConfig:
    """Tests for GoogleAdsStoreSalesConfig model."""

    @pytest.fixture
    def source_config(self) -> SnowflakeSourceConfig:
        return SnowflakeSourceConfig(snowflake_block_name="test-sf-block")

    @pytest.fixture
    def country_config(self) -> CountryConfig:
        return CountryConfig(
            country_code="DE",
            client_id="123456789",
            account_name="Douglas DE",
            conversion_action_id="987654321",
        )

    @pytest.fixture
    def google_ads_config(self) -> GoogleAdsConfig:
        return GoogleAdsConfig(credentials_block_name="test-creds")

    def test_full_config_composition(
        self,
        source_config: SnowflakeSourceConfig,
        country_config: CountryConfig,
        google_ads_config: GoogleAdsConfig,
    ) -> None:
        config = GoogleAdsStoreSalesConfig(
            env="PROD",
            source_config=source_config,
            country_config=country_config,
            google_ads_config=google_ads_config,
        )
        assert config.env == "PROD"
        assert config.source_config == source_config
        assert config.country_config == country_config
        assert config.google_ads_config == google_ads_config

    def test_prod_env_uses_info_log_level(
        self,
        source_config: SnowflakeSourceConfig,
        country_config: CountryConfig,
        google_ads_config: GoogleAdsConfig,
    ) -> None:
        config = GoogleAdsStoreSalesConfig(
            env="PROD",
            source_config=source_config,
            country_config=country_config,
            google_ads_config=google_ads_config,
        )
        assert config.log_level == "INFO"

    def test_dev_env_sets_debug_log_level(
        self,
        source_config: SnowflakeSourceConfig,
        country_config: CountryConfig,
        google_ads_config: GoogleAdsConfig,
    ) -> None:
        config = GoogleAdsStoreSalesConfig(
            env="DEV",
            source_config=source_config,
            country_config=country_config,
            google_ads_config=google_ads_config,
        )
        assert config.log_level == "DEBUG"

    def test_state_config_connector_name_set_from_country_code(
        self,
        source_config: SnowflakeSourceConfig,
        country_config: CountryConfig,
        google_ads_config: GoogleAdsConfig,
    ) -> None:
        config = GoogleAdsStoreSalesConfig(
            env="PROD",
            source_config=source_config,
            country_config=country_config,
            google_ads_config=google_ads_config,
        )
        assert config.state_config.connector_name == "google_ads_store_sales_DE"

    def test_missing_env_raises(
        self,
        source_config: SnowflakeSourceConfig,
        country_config: CountryConfig,
        google_ads_config: GoogleAdsConfig,
    ) -> None:
        with pytest.raises(ValidationError):
            GoogleAdsStoreSalesConfig(  # type: ignore[call-arg]
                source_config=source_config,
                country_config=country_config,
                google_ads_config=google_ads_config,
            )

    def test_default_max_rows_per_job(
        self,
        source_config: SnowflakeSourceConfig,
        country_config: CountryConfig,
        google_ads_config: GoogleAdsConfig,
    ) -> None:
        config = GoogleAdsStoreSalesConfig(
            env="PROD",
            source_config=source_config,
            country_config=country_config,
            google_ads_config=google_ads_config,
        )
        assert config.max_rows_per_job == 1_000_000
