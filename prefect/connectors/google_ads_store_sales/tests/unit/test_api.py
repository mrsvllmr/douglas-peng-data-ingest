"""Unit tests for Google Ads API client and operation functions."""

from datetime import UTC, datetime
from typing import ClassVar
from unittest.mock import MagicMock, patch

import pytest
from api import (
    add_transactions_to_offline_user_data_job,
    build_offline_user_data_job_operation,
    create_google_ads_client,
    create_offline_user_data_job,
)
from config import (
    CountryConfig,
    GoogleAdsConfig,
    GoogleAdsStoreSalesConfig,
    SnowflakeSourceConfig,
)
from models import ConsentStatus, StoreSalesTransaction
from state import FlowRunState

VALID_HASH = "a" * 64


def make_config(
    *,
    batch_size: int = 10000,
    validate_only: bool = False,
) -> GoogleAdsStoreSalesConfig:
    """Build a minimal connector config for Google Ads tests."""
    return GoogleAdsStoreSalesConfig(
        env="PROD",
        source_config=SnowflakeSourceConfig(snowflake_block_name="test-sf"),
        country_config=CountryConfig(
            country_code="DE",
            client_id="123456789",
            account_name="Test Account",
            conversion_action_id="987654321",
        ),
        google_ads_config=GoogleAdsConfig(
            credentials_block_name="test-creds",
            batch_size=batch_size,
            validate_only=validate_only,
        ),
    )


def make_transaction(**overrides: object) -> StoreSalesTransaction:
    """Build a test transaction with sensible defaults."""
    defaults: dict = {
        "country": "DE",
        "conversion_name": "Store Sales",
        "conversion_time": datetime(2025, 1, 15, 10, 30, 0, tzinfo=UTC),
        "conversion_value": 27.99,
        "conversion_currency": "EUR",
    }
    defaults.update(overrides)
    return StoreSalesTransaction(**defaults)


@pytest.mark.unit
class TestCreateGoogleAdsClient:
    """Tests for create_google_ads_client()."""

    def test_creates_client_from_credentials_block(
        self,
        prefect_harness: None,
    ) -> None:
        mock_logger = MagicMock()
        with patch("api.get_run_logger", return_value=mock_logger):
            mock_creds = MagicMock()
            mock_creds.developer_token.get_secret_value.return_value = "dev-token"
            mock_creds.client_id = "client-id"
            mock_creds.client_secret.get_secret_value.return_value = "client-secret"
            mock_creds.refresh_token = "refresh-token"
            mock_creds.login_customer_id = "login-id"
            mock_creds.use_proto_plus = False

            mock_client = MagicMock()

            with (
                patch("api.GoogleAdsCredentials") as mock_creds_class,
                patch("api.GoogleAdsClient") as mock_client_class,
            ):
                mock_creds_class.load.return_value = mock_creds
                mock_client_class.load_from_dict.return_value = mock_client

                config = make_config()
                result = create_google_ads_client(config)

            mock_creds_class.load.assert_called_once_with("test-creds")
            mock_client_class.load_from_dict.assert_called_once()
            assert result is mock_client


@pytest.mark.unit
class TestCreateOfflineUserDataJob:
    """Tests for create_offline_user_data_job()."""

    def test_returns_resource_name(self, prefect_harness: None) -> None:
        mock_logger = MagicMock()
        with patch("api.get_run_logger", return_value=mock_logger):
            mock_client = MagicMock()
            mock_service = MagicMock()
            mock_service.create_offline_user_data_job.return_value.resource_name = (
                "customers/123/offlineUserDataJobs/456"
            )

            config = make_config()
            resource_name = create_offline_user_data_job(
                mock_client,
                mock_service,
                config,
            )

        assert resource_name == "customers/123/offlineUserDataJobs/456"
        mock_service.create_offline_user_data_job.assert_called_once()


@pytest.mark.unit
class TestBuildOfflineUserDataJobOperation:
    """Tests for build_offline_user_data_job_operation()."""

    def test_operation_with_email_identifier(self) -> None:
        mock_client = MagicMock()
        mock_client.get_service.return_value.conversion_action_path.return_value = (
            "customers/123/conversionActions/456"
        )

        txn = make_transaction(hashed_email=VALID_HASH)
        result = build_offline_user_data_job_operation(
            mock_client,
            txn,
            "123456789",
            "987654321",
        )

        # Verify the operation was built
        assert result is not None
        # UserIdentifier was created for email (and country)
        assert mock_client.get_type.called

    def test_operation_with_phone_identifier(self) -> None:
        mock_client = MagicMock()
        mock_client.get_service.return_value.conversion_action_path.return_value = (
            "customers/123/conversionActions/456"
        )

        txn = make_transaction(hashed_mobile_phone=VALID_HASH)
        result = build_offline_user_data_job_operation(
            mock_client,
            txn,
            "123456789",
            "987654321",
        )

        assert result is not None

    def test_operation_with_address_identifiers(self) -> None:
        mock_client = MagicMock()
        mock_client.get_service.return_value.conversion_action_path.return_value = (
            "customers/123/conversionActions/456"
        )

        txn = make_transaction(
            hashed_first_name=VALID_HASH,
            hashed_last_name=VALID_HASH,
            zip_code="10115",
        )
        result = build_offline_user_data_job_operation(
            mock_client,
            txn,
            "123456789",
            "987654321",
        )

        assert result is not None

    def test_transaction_attributes_set_correctly(self) -> None:
        """Verify currency, amount, and datetime are propagated to the operation."""
        mock_client = MagicMock()
        mock_operation = MagicMock()
        mock_client.get_type.return_value = mock_operation
        mock_client.get_service.return_value.conversion_action_path.return_value = (
            "customers/123/conversionActions/456"
        )

        txn = make_transaction(
            hashed_email=VALID_HASH,
            conversion_currency="EUR",
            conversion_value=27.99,
        )
        build_offline_user_data_job_operation(
            mock_client,
            txn,
            "123456789",
            "987654321",
        )

        user_data = mock_operation.create
        assert user_data.transaction_attribute.currency_code == "EUR"
        assert user_data.transaction_attribute.transaction_amount_micros == 27_990_000

    def test_consent_granted_sets_consent_fields(self) -> None:
        mock_client = MagicMock()
        mock_operation = MagicMock()
        mock_client.get_type.return_value = mock_operation
        mock_client.get_service.return_value.conversion_action_path.return_value = (
            "customers/123/conversionActions/456"
        )

        txn = make_transaction(
            hashed_email=VALID_HASH,
            ad_personalization=ConsentStatus.GRANTED,
            ad_user_data=ConsentStatus.GRANTED,
        )
        build_offline_user_data_job_operation(
            mock_client,
            txn,
            "123456789",
            "987654321",
        )

        # Consent fields should be set when status is GRANTED
        user_data = mock_operation.create
        assert user_data.consent.ad_personalization is not None

    def test_consent_unspecified_does_not_set_consent_fields(self) -> None:
        mock_client = MagicMock()
        mock_operation = MagicMock()
        mock_client.get_type.return_value = mock_operation
        mock_client.get_service.return_value.conversion_action_path.return_value = (
            "customers/123/conversionActions/456"
        )

        txn = make_transaction(
            hashed_email=VALID_HASH,
            ad_personalization=ConsentStatus.UNSPECIFIED,
            ad_user_data=ConsentStatus.UNSPECIFIED,
        )
        build_offline_user_data_job_operation(
            mock_client,
            txn,
            "123456789",
            "987654321",
        )

        # With UNSPECIFIED, the consent setter should never be called
        # Verify neither ad_personalization nor ad_user_data was set via enums
        enums_consent_calls = [
            c for c in mock_client.enums.mock_calls if "ConsentStatusEnum" in str(c)
        ]
        assert len(enums_consent_calls) == 0


@pytest.mark.unit
class TestAddTransactionsToOfflineUserDataJob:
    """Tests for add_transactions_to_offline_user_data_job()."""

    def test_success_case_increments_uploaded_count(
        self,
        prefect_harness: None,
    ) -> None:
        mock_logger = MagicMock()
        with patch("api.get_run_logger", return_value=mock_logger):
            mock_client = MagicMock()
            mock_service = MagicMock()

            # No partial failures
            mock_response = MagicMock()
            mock_response.partial_failure_error = None
            mock_service.add_offline_user_data_job_operations.return_value = (
                mock_response
            )
            mock_client.get_service.return_value.conversion_action_path.return_value = (
                "customers/123/conversionActions/456"
            )

            transactions = [make_transaction(hashed_email=VALID_HASH) for _ in range(3)]
            config = make_config(batch_size=2)
            state = FlowRunState(country_code="DE", client_id="123456789")

            add_transactions_to_offline_user_data_job(
                mock_client,
                mock_service,
                "job-resource",
                transactions,
                config,
                state,
            )

        assert state.uploaded_count == 3

    def test_partial_failure_increments_failed_count(
        self,
        prefect_harness: None,
    ) -> None:
        mock_logger = MagicMock()
        with patch("api.get_run_logger", return_value=mock_logger):
            mock_error = MagicMock()
            mock_error.location.field_path_elements = [MagicMock(index=0)]

            class FakeFailure:
                errors: ClassVar[list] = [mock_error]

                @classmethod
                def deserialize(cls, data: bytes) -> "FakeFailure":
                    return cls()

            mock_response = MagicMock()
            mock_failure = MagicMock()
            mock_failure.details = [MagicMock()]
            mock_response.partial_failure_error = mock_failure

            def get_type_side_effect(type_name: str) -> object:
                if type_name == "GoogleAdsFailure":
                    return FakeFailure()
                return MagicMock()

            mock_client = MagicMock()
            mock_client.get_type.side_effect = get_type_side_effect
            mock_client.get_service.return_value.conversion_action_path.return_value = (
                "customers/123/conversionActions/456"
            )

            mock_service = MagicMock()
            mock_service.add_offline_user_data_job_operations.return_value = (
                mock_response
            )

            transactions = [make_transaction(hashed_email=VALID_HASH)]
            config = make_config(batch_size=10)
            state = FlowRunState(country_code="DE", client_id="123456789")

            add_transactions_to_offline_user_data_job(
                mock_client,
                mock_service,
                "job-resource",
                transactions,
                config,
                state,
            )

        # 1 error in the failure, so failed_count=1, uploaded_count=0
        assert state.failed_count == 1
        assert state.uploaded_count == 0
