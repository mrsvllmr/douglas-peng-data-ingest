"""Unit tests for Google Ads job status checking."""

from unittest.mock import MagicMock, patch

import pytest
from config import (
    CountryConfig,
    GoogleAdsConfig,
    GoogleAdsStoreSalesConfig,
    SnowflakeSourceConfig,
)
from status import _get_job_status, check_job_status


def make_config(*, validate_only: bool = False) -> GoogleAdsStoreSalesConfig:
    """Build a minimal connector config for status tests."""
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
            validate_only=validate_only,
            job_status_check_timeout=1,
            job_status_check_interval=1,
        ),
    )


@pytest.mark.unit
class TestGetJobStatus:
    """Tests for _get_job_status() helper."""

    def test_returns_status_and_job_on_success(self) -> None:
        mock_job = MagicMock()
        mock_job.status.name = "SUCCESS"

        mock_row = MagicMock()
        mock_row.offline_user_data_job = mock_job

        mock_service = MagicMock()
        mock_service.search.return_value = [mock_row]

        status, job = _get_job_status(mock_service, "123456789", "customers/1/jobs/1")

        assert status == "SUCCESS"
        assert job is mock_job

    def test_raises_value_error_when_job_not_found(self) -> None:
        mock_service = MagicMock()
        mock_service.search.return_value = []

        with pytest.raises(ValueError, match="Job not found"):
            _get_job_status(mock_service, "123456789", "customers/1/jobs/999")


@pytest.mark.unit
class TestCheckJobStatusTask:
    """Tests for check_job_status Prefect task (via .fn())."""

    def test_success_status_returns_success(self, prefect_harness: None) -> None:
        mock_logger = MagicMock()
        with patch("status.get_run_logger", return_value=mock_logger):
            mock_job = MagicMock()
            mock_job.status.name = "SUCCESS"
            mock_row = MagicMock()
            mock_row.offline_user_data_job = mock_job

            mock_service = MagicMock()
            mock_service.search.return_value = [mock_row]

            mock_client = MagicMock()
            mock_client.get_service.return_value = mock_service

            config = make_config()
            result = check_job_status.fn(mock_client, "customers/1/jobs/1", config)

        assert result == "SUCCESS"

    def test_failed_status_raises_runtime_error(self, prefect_harness: None) -> None:
        mock_logger = MagicMock()
        with patch("status.get_run_logger", return_value=mock_logger):
            mock_job = MagicMock()
            mock_job.status.name = "FAILED"
            mock_job.failure_reason = "UNKNOWN"
            mock_row = MagicMock()
            mock_row.offline_user_data_job = mock_job

            mock_service = MagicMock()
            mock_service.search.return_value = [mock_row]

            mock_client = MagicMock()
            mock_client.get_service.return_value = mock_service

            config = make_config()

            with pytest.raises(RuntimeError, match="Google Ads job failed"):
                check_job_status.fn(mock_client, "customers/1/jobs/1", config)

    def test_unexpected_status_logs_warning_and_returns_it(
        self,
        prefect_harness: None,
    ) -> None:
        mock_logger = MagicMock()
        with patch("status.get_run_logger", return_value=mock_logger):
            mock_job = MagicMock()
            mock_job.status.name = "CANCELLED"
            mock_row = MagicMock()
            mock_row.offline_user_data_job = mock_job

            mock_service = MagicMock()
            mock_service.search.return_value = [mock_row]

            mock_client = MagicMock()
            mock_client.get_service.return_value = mock_service

            config = make_config()
            result = check_job_status.fn(mock_client, "customers/1/jobs/1", config)

        assert result == "CANCELLED"
        mock_logger.warning.assert_called()
