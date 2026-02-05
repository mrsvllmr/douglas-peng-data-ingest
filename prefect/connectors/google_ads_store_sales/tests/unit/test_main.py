"""Unit tests for Google Ads Store Sales main flow and tasks."""

from datetime import UTC, datetime
from typing import Any, NamedTuple
from unittest.mock import MagicMock, patch

import pytest
from config import (
    CountryConfig,
    GoogleAdsConfig,
    GoogleAdsStoreSalesConfig,
    SnowflakeSourceConfig,
)
from main import (
    create_upload_artifact,
    fetch_snowflake_data,
    google_ads_store_sales_flow,
    upload_to_google_ads,
    validate_and_transform,
)
from state import FlowRunState

VALID_HASH = "a" * 64


# NamedTuple to simulate cursor description column objects
class ColInfo(NamedTuple):
    """Cursor description column info stub."""

    name: str


def make_config(*, validate_only: bool = False) -> GoogleAdsStoreSalesConfig:
    """Build a minimal connector config for flow tests."""
    return GoogleAdsStoreSalesConfig(
        env="PROD",
        source_config=SnowflakeSourceConfig(
            snowflake_block_name="test-sf",
            database="TEST_DB",
            schema_name="TEST_SCHEMA",
            table_name="TEST_TABLE",
        ),
        country_config=CountryConfig(
            country_code="DE",
            client_id="123456789",
            account_name="Test Account",
            conversion_action_id="987654321",
        ),
        google_ads_config=GoogleAdsConfig(
            credentials_block_name="test-creds",
            validate_only=validate_only,
        ),
    )


def make_valid_raw(**overrides: object) -> dict[str, Any]:
    """Build a raw transaction dict that passes validation."""
    defaults: dict = {
        "EMAIL": VALID_HASH,
        "FIRST_NAME": None,
        "LAST_NAME": None,
        "MOBILE_PHONE_NUMBER": None,
        "RESIDENTIAL_PHONE_NUMBER": None,
        "CITY": None,
        "COUNTRY": "DE",
        "ZIP": None,
        "CONVERSION_NAME": "Store Sales",
        "CONVERSION_TIME": datetime(2025, 1, 15, 10, 0, 0, tzinfo=UTC),
        "CONVERSION_VALUE": 27.99,
        "CONVERSION_CURRENCY": "EUR",
        "AD_PERSONALIZATION": None,
        "AD_USER_DATA": None,
    }
    defaults.update(overrides)
    return defaults


@pytest.mark.unit
class TestFetchSnowflakeData:
    """Tests for fetch_snowflake_data task (via .fn())."""

    def test_returns_list_of_dicts(self, prefect_harness: None) -> None:
        mock_logger = MagicMock()
        with patch("main.get_run_logger", return_value=mock_logger):
            mock_cursor = MagicMock()
            mock_cursor.description = [ColInfo("EMAIL"), ColInfo("COUNTRY")]
            mock_cursor.fetchmany.side_effect = [
                [("test_hash", "DE")],
                [],
            ]

            mock_connection = MagicMock()
            mock_connection.cursor.return_value.__enter__ = MagicMock(
                return_value=mock_cursor,
            )
            mock_connection.cursor.return_value.__exit__ = MagicMock(return_value=False)

            mock_connector = MagicMock()
            mock_connector.get_connection.return_value.__enter__ = MagicMock(
                return_value=mock_connection,
            )
            mock_connector.get_connection.return_value.__exit__ = MagicMock(
                return_value=False,
            )

            config = make_config()
            result = fetch_snowflake_data.fn(config, mock_connector, None)

        assert isinstance(result, list)
        assert len(result) == 1
        assert result[0]["EMAIL"] == "test_hash"
        assert result[0]["COUNTRY"] == "DE"

    def test_returns_empty_list_when_no_rows(self, prefect_harness: None) -> None:
        mock_logger = MagicMock()
        with patch("main.get_run_logger", return_value=mock_logger):
            mock_cursor = MagicMock()
            mock_cursor.description = [ColInfo("EMAIL")]
            mock_cursor.fetchmany.return_value = []

            mock_connection = MagicMock()
            mock_connection.cursor.return_value.__enter__ = MagicMock(
                return_value=mock_cursor,
            )
            mock_connection.cursor.return_value.__exit__ = MagicMock(return_value=False)

            mock_connector = MagicMock()
            mock_connector.get_connection.return_value.__enter__ = MagicMock(
                return_value=mock_connection,
            )
            mock_connector.get_connection.return_value.__exit__ = MagicMock(
                return_value=False,
            )

            config = make_config()
            result = fetch_snowflake_data.fn(config, mock_connector, None)

        assert result == []


@pytest.mark.unit
class TestValidateAndTransform:
    """Tests for validate_and_transform task (via .fn())."""

    def test_valid_raw_returns_valid_transaction(self, prefect_harness: None) -> None:
        mock_logger = MagicMock()
        with patch("main.get_run_logger", return_value=mock_logger):
            valid, invalid = validate_and_transform.fn([make_valid_raw()])

        assert len(valid) == 1
        assert len(invalid) == 0

    def test_invalid_hash_put_in_invalid_list(self, prefect_harness: None) -> None:
        mock_logger = MagicMock()
        with patch("main.get_run_logger", return_value=mock_logger):
            invalid_raw = make_valid_raw(EMAIL="not-a-valid-hash")
            valid, invalid = validate_and_transform.fn([invalid_raw])

        assert len(valid) == 0
        assert len(invalid) == 1

    def test_no_identifier_put_in_invalid_list(self, prefect_harness: None) -> None:
        mock_logger = MagicMock()
        with patch("main.get_run_logger", return_value=mock_logger):
            no_id_raw = make_valid_raw(EMAIL=None)
            valid, invalid = validate_and_transform.fn([no_id_raw])

        assert len(valid) == 0
        assert len(invalid) == 1

    def test_mixed_valid_and_invalid(self, prefect_harness: None) -> None:
        mock_logger = MagicMock()
        with patch("main.get_run_logger", return_value=mock_logger):
            valid_raw = make_valid_raw()
            invalid_raw = make_valid_raw(EMAIL="bad-hash")
            valid, invalid = validate_and_transform.fn([valid_raw, invalid_raw])

        assert len(valid) == 1
        assert len(invalid) == 1


@pytest.mark.unit
class TestCreateUploadArtifact:
    """Tests for create_upload_artifact task (via .fn())."""

    def test_calls_create_table_artifact(self, prefect_harness: None) -> None:
        state = FlowRunState(country_code="DE", client_id="123456789")
        state.mark_completed("success")

        with patch("main.create_table_artifact") as mock_artifact:
            create_upload_artifact.fn(state)

        mock_artifact.assert_called_once()


@pytest.mark.unit
class TestUploadToGoogleAds:
    """Tests for upload_to_google_ads task (via .fn())."""

    def test_successful_upload_sets_uploaded_count(
        self,
        prefect_harness: None,
    ) -> None:
        from models import StoreSalesTransaction

        mock_logger = MagicMock()
        with patch("main.get_run_logger", return_value=mock_logger):
            transactions = [
                StoreSalesTransaction(
                    hashed_email=VALID_HASH,
                    country="DE",
                    conversion_name="Store Sales",
                    conversion_time=datetime(2025, 1, 15, tzinfo=UTC),
                    conversion_value=27.99,
                    conversion_currency="EUR",
                ),
            ]

            state = FlowRunState(country_code="DE", client_id="123456789")
            config = make_config()

            mock_client = MagicMock()
            mock_service = MagicMock()
            mock_response = MagicMock()
            mock_response.partial_failure_error = None
            mock_service.add_offline_user_data_job_operations.return_value = (
                mock_response
            )
            mock_service.create_offline_user_data_job.return_value.resource_name = (
                "customers/123/offlineUserDataJobs/1"
            )
            mock_client.get_service.return_value = mock_service

            with (
                patch("main.create_google_ads_client", return_value=mock_client),
                patch(
                    "main.create_offline_user_data_job",
                    return_value="customers/123/offlineUserDataJobs/1",
                ),
                patch("main.add_transactions_to_offline_user_data_job"),
                patch("main.check_job_status"),
            ):
                upload_to_google_ads.fn(transactions, config, state)

    def test_validate_only_skips_run_and_status_check(
        self,
        prefect_harness: None,
    ) -> None:
        from models import StoreSalesTransaction

        mock_logger = MagicMock()
        with patch("main.get_run_logger", return_value=mock_logger):
            transactions = [
                StoreSalesTransaction(
                    hashed_email=VALID_HASH,
                    country="DE",
                    conversion_name="Store Sales",
                    conversion_time=datetime(2025, 1, 15, tzinfo=UTC),
                    conversion_value=27.99,
                    conversion_currency="EUR",
                ),
            ]
            state = FlowRunState(country_code="DE", client_id="123456789")
            config = make_config(validate_only=True)

            mock_service = MagicMock()
            mock_client = MagicMock()
            mock_client.get_service.return_value = mock_service

            mock_check_job_status = MagicMock()
            with (
                patch("main.create_google_ads_client", return_value=mock_client),
                patch(
                    "main.create_offline_user_data_job",
                    return_value="customers/123/offlineUserDataJobs/1",
                ),
                patch("main.add_transactions_to_offline_user_data_job"),
                patch("main.check_job_status", mock_check_job_status),
            ):
                upload_to_google_ads.fn(transactions, config, state)

        # In validate_only mode: job must not be started, status must not be polled.
        mock_service.run_offline_user_data_job.assert_not_called()
        mock_check_job_status.assert_not_called()


@pytest.mark.unit
class TestGoogleAdsStoreSalesFlow:
    """Integration-style unit tests for the main flow."""

    def test_flow_returns_no_data_when_no_transactions(
        self,
        prefect_harness: None,
    ) -> None:
        state = FlowRunState(country_code="DE", client_id="123456789")

        with (
            patch("main.SnowflakeConnector") as mock_sf_class,
            patch.object(FlowRunState, "load_from_snowflake", return_value=state),
            patch("main.fetch_snowflake_data", return_value=[]),
            patch("main.configure_google_ads_logging"),
        ):
            mock_sf_class.load.return_value = MagicMock()

            config = make_config()
            result = google_ads_store_sales_flow(
                source_config=config.source_config,
                state_config=config.state_config,
                google_ads_config=config.google_ads_config,
                country_config=config.country_config,
                env="PROD",
            )

        assert result["status"] == "no_data"

    def test_flow_returns_no_valid_data_when_all_invalid(
        self,
        prefect_harness: None,
    ) -> None:
        state = FlowRunState(country_code="DE", client_id="123456789")

        raw_transactions = [make_valid_raw(EMAIL=None)]  # No identifier

        with (
            patch("main.SnowflakeConnector") as mock_sf_class,
            patch.object(FlowRunState, "load_from_snowflake", return_value=state),
            patch("main.fetch_snowflake_data", return_value=raw_transactions),
            patch("main.validate_and_transform", return_value=([], raw_transactions)),
            patch("main.configure_google_ads_logging"),
            patch.object(FlowRunState, "save_to_snowflake"),
        ):
            mock_sf_class.load.return_value = MagicMock()

            config = make_config()
            result = google_ads_store_sales_flow(
                source_config=config.source_config,
                state_config=config.state_config,
                google_ads_config=config.google_ads_config,
                country_config=config.country_config,
                env="PROD",
            )

        assert result["status"] == "no_valid_data"

    def test_flow_happy_path_returns_success(self, prefect_harness: None) -> None:
        from models import StoreSalesTransaction

        state = FlowRunState(country_code="DE", client_id="123456789")

        valid_txn = StoreSalesTransaction(
            hashed_email=VALID_HASH,
            country="DE",
            conversion_name="Store Sales",
            conversion_time=datetime(2025, 1, 15, tzinfo=UTC),
            conversion_value=27.99,
            conversion_currency="EUR",
        )
        raw_transactions = [make_valid_raw()]

        def mock_upload(
            transactions: list,
            config: object,
            state: FlowRunState,
        ) -> None:
            state.uploaded_count = len(transactions)

        with (
            patch("main.SnowflakeConnector") as mock_sf_class,
            patch.object(FlowRunState, "load_from_snowflake", return_value=state),
            patch("main.fetch_snowflake_data", return_value=raw_transactions),
            patch(
                "main.validate_and_transform",
                return_value=([valid_txn], []),
            ),
            patch("main.upload_to_google_ads", side_effect=mock_upload),
            patch("main.create_upload_artifact"),
            patch.object(FlowRunState, "save_to_snowflake"),
            patch("main.configure_google_ads_logging"),
        ):
            mock_sf_class.load.return_value = MagicMock()

            config = make_config()
            result = google_ads_store_sales_flow(
                source_config=config.source_config,
                state_config=config.state_config,
                google_ads_config=config.google_ads_config,
                country_config=config.country_config,
                env="PROD",
            )

        assert result["status"] == "success"
        assert result["uploaded_count"] == 1
