"""Unit tests for Google Ads Store Sales utility functions."""

import logging
from datetime import UTC, datetime
from typing import ClassVar
from unittest.mock import MagicMock

import pytest
from config import SnowflakeSourceConfig
from models import ConsentStatus
from pytest_mock import MockerFixture
from utils import (
    build_snowflake_query,
    configure_google_ads_logging,
    generate_google_ads_config_dict,
    log_google_ads_failures,
    map_consent_status,
)


@pytest.fixture
def source_config() -> SnowflakeSourceConfig:
    """Provide a standard SnowflakeSourceConfig for query tests."""
    return SnowflakeSourceConfig(
        snowflake_block_name="test-block",
        database="TEST_DB",
        schema_name="TEST_SCHEMA",
        table_name="TEST_TABLE",
        cursor_field="CONVERSION_TIME",
    )


@pytest.mark.unit
class TestMapConsentStatus:
    """Tests for map_consent_status()."""

    def test_granted_string_returns_granted(self) -> None:
        assert map_consent_status("Granted") == ConsentStatus.GRANTED

    def test_denied_uppercase_returns_denied(self) -> None:
        assert map_consent_status("DENIED") == ConsentStatus.DENIED

    def test_denied_lowercase_returns_denied(self) -> None:
        assert map_consent_status("denied") == ConsentStatus.DENIED

    def test_none_returns_unspecified(self) -> None:
        assert map_consent_status(None) == ConsentStatus.UNSPECIFIED

    def test_empty_string_returns_unspecified(self) -> None:
        assert map_consent_status("") == ConsentStatus.UNSPECIFIED

    def test_whitespace_string_returns_unspecified(self) -> None:
        assert map_consent_status("   ") == ConsentStatus.UNSPECIFIED

    def test_whitespace_around_granted_normalised(self) -> None:
        assert map_consent_status("  granted  ") == ConsentStatus.GRANTED

    def test_unknown_value_returns_unspecified(self) -> None:
        assert map_consent_status("unknown_value") == ConsentStatus.UNSPECIFIED


@pytest.mark.unit
class TestBuildSnowflakeQuery:
    """Tests for build_snowflake_query()."""

    def test_basic_query_contains_country_filter(
        self,
        source_config: SnowflakeSourceConfig,
    ) -> None:
        query = build_snowflake_query(source_config, "DE")
        assert "WHERE COUNTRY = 'DE'" in query

    def test_query_contains_full_table_name(
        self,
        source_config: SnowflakeSourceConfig,
    ) -> None:
        query = build_snowflake_query(source_config, "DE")
        assert "TEST_DB.TEST_SCHEMA.TEST_TABLE" in query

    def test_query_with_last_cursor_contains_cursor_filter(
        self,
        source_config: SnowflakeSourceConfig,
    ) -> None:
        last_cursor = datetime(2025, 1, 1, 0, 0, 0, tzinfo=UTC)
        query = build_snowflake_query(source_config, "DE", last_cursor=last_cursor)
        assert "CONVERSION_TIME" in query
        assert "2025-01-01" in query

    def test_query_with_max_rows_contains_limit(
        self,
        source_config: SnowflakeSourceConfig,
    ) -> None:
        query = build_snowflake_query(source_config, "DE", max_rows=100)
        assert "LIMIT 100" in query

    def test_query_without_max_rows_has_no_limit(
        self,
        source_config: SnowflakeSourceConfig,
    ) -> None:
        query = build_snowflake_query(source_config, "DE")
        assert "LIMIT" not in query

    def test_invalid_country_code_with_digit_raises(
        self,
        source_config: SnowflakeSourceConfig,
    ) -> None:
        with pytest.raises(ValueError, match="country_code"):
            build_snowflake_query(source_config, "XY1")

    def test_lowercase_country_code_raises(
        self,
        source_config: SnowflakeSourceConfig,
    ) -> None:
        with pytest.raises(ValueError, match="country_code"):
            build_snowflake_query(source_config, "de")

    def test_valid_two_letter_uppercase_code_accepted(
        self,
        source_config: SnowflakeSourceConfig,
    ) -> None:
        # Should not raise
        query = build_snowflake_query(source_config, "NL")
        assert "WHERE COUNTRY = 'NL'" in query


@pytest.mark.unit
class TestGenerateGoogleAdsConfigDict:
    """Tests for generate_google_ads_config_dict()."""

    def test_returns_all_expected_keys(self) -> None:
        result = generate_google_ads_config_dict(
            developer_token="dev-token",
            client_id="client-id",
            client_secret="client-secret",
            refresh_token="refresh-token",
            login_customer_id="login-id",
        )
        assert result["developer_token"] == "dev-token"
        assert result["client_id"] == "client-id"
        assert result["client_secret"] == "client-secret"
        assert result["refresh_token"] == "refresh-token"
        assert result["login_customer_id"] == "login-id"
        assert result["use_proto_plus"] is False

    def test_use_proto_plus_default_is_false(self) -> None:
        result = generate_google_ads_config_dict(
            developer_token="t",
            client_id="c",
            client_secret="s",
            refresh_token="r",
            login_customer_id="l",
        )
        assert result["use_proto_plus"] is False

    def test_use_proto_plus_can_be_set_true(self) -> None:
        result = generate_google_ads_config_dict(
            developer_token="t",
            client_id="c",
            client_secret="s",
            refresh_token="r",
            login_customer_id="l",
            use_proto_plus=True,
        )
        assert result["use_proto_plus"] is True


@pytest.mark.unit
class TestConfigureGoogleAdsLogging:
    """Tests for configure_google_ads_logging()."""

    def test_sets_debug_level(self) -> None:
        configure_google_ads_logging("DEBUG")
        google_ads_logger = logging.getLogger("google.ads.googleads.client")
        assert google_ads_logger.level == logging.DEBUG

    def test_sets_info_level(self) -> None:
        configure_google_ads_logging("INFO")
        google_ads_logger = logging.getLogger("google.ads.googleads.client")
        assert google_ads_logger.level == logging.INFO

    def test_sets_warning_level(self) -> None:
        configure_google_ads_logging("WARNING")
        google_ads_logger = logging.getLogger("google.ads.googleads.client")
        assert google_ads_logger.level == logging.WARNING


@pytest.mark.unit
class TestLogGoogleAdsFailures:
    """Tests for log_google_ads_failures()."""

    def test_logs_warning_for_each_error(self, mocker: MockerFixture) -> None:
        mock_logger = mocker.patch("utils.logger")

        mock_error = MagicMock()
        mock_error.location.field_path_elements = [MagicMock(index=0)]
        mock_error.message = "Test error"
        mock_error.error_code = "SOME_ERROR"

        class FakeFailure:
            errors: ClassVar[list] = [mock_error]

            @classmethod
            def deserialize(cls, data: bytes) -> "FakeFailure":
                return cls()

        mock_detail = MagicMock()
        mock_status = MagicMock()
        mock_status.details = [mock_detail]

        mock_client = MagicMock()
        mock_client.get_type.return_value = FakeFailure()

        log_google_ads_failures(mock_client, mock_status)

        mock_logger.warning.assert_called_once()

    def test_no_warning_when_no_details(self, mocker: MockerFixture) -> None:
        mock_logger = mocker.patch("utils.logger")

        mock_status = MagicMock()
        mock_status.details = []
        mock_client = MagicMock()

        log_google_ads_failures(mock_client, mock_status)

        mock_logger.warning.assert_not_called()
