"""Unit tests for Meta Conversions API client.

All test tokens in this file are safe test data and can be ignored for security linting.
"""
# ruff: noqa: S105

from __future__ import annotations

import time
from unittest.mock import MagicMock, patch

import pytest
import requests
from api import MetaConversionsAPIClient
from config import MetaApiConfig
from models import (
    CustomData,
    MetaEvent,
    MetaEventBatch,
    UserData,
)


@pytest.fixture
def meta_api_config() -> MetaApiConfig:
    """Fixture providing MetaApiConfig for testing."""
    return MetaApiConfig(
        credentials_block_name="test-meta-credentials",
        api_batch_size=1000,
        api_version="v21.0",
        test_event_code=None,
        max_retries=3,
    )


@pytest.fixture
def meta_api_config_with_test_code() -> MetaApiConfig:
    """Fixture providing MetaApiConfig with test event code."""
    return MetaApiConfig(
        credentials_block_name="test-meta-credentials",
        api_batch_size=1000,
        api_version="v21.0",
        test_event_code="TEST12345",
        max_retries=3,
    )


@pytest.fixture
def sample_event_batch() -> MetaEventBatch:
    """Fixture providing a sample event batch."""
    # Use recent timestamp (1 hour ago) to pass 62-day validation
    recent_timestamp = int(time.time()) - 3600
    event = MetaEvent(
        event_name="Purchase",
        event_time=recent_timestamp,
        event_id="order_12345",
        user_data=UserData(
            em=["hashed_email@example.com"],
            ph=["+1234567890"],
        ),
        custom_data=CustomData(
            value=99.99,
            currency="USD",
            order_id="order_12345",
        ),
    )
    return MetaEventBatch(data=[event])


@pytest.mark.unit
class TestMetaConversionsAPIClient:
    """Test MetaConversionsAPIClient class."""

    def test_client_initialization(self, meta_api_config: MetaApiConfig) -> None:
        """Test creating client with config."""
        client = MetaConversionsAPIClient(meta_api_config)

        assert client.config == meta_api_config
        assert client.dataset_id is None
        assert client.access_token is None
        assert client.base_url == "https://graph.facebook.com/v21.0"

    def test_client_initialization_with_different_api_version(self) -> None:
        """Test base URL construction with different API version."""
        config = MetaApiConfig(
            credentials_block_name="test-meta-credentials",
            api_version="v22.0",
        )
        client = MetaConversionsAPIClient(config)

        assert client.base_url == "https://graph.facebook.com/v22.0"

    def test_build_api_url(self, meta_api_config: MetaApiConfig) -> None:
        """Test URL construction with api_version and dataset_id."""
        client = MetaConversionsAPIClient(meta_api_config)
        client.dataset_id = "123456789"

        url = client._build_api_url()  # noqa: SLF001

        assert url == "https://graph.facebook.com/v21.0/123456789/events"

    def test_build_api_url_without_dataset_id(
        self,
        meta_api_config: MetaApiConfig,
    ) -> None:
        """Test URL construction raises error without dataset_id."""
        client = MetaConversionsAPIClient(meta_api_config)

        with pytest.raises(ValueError, match="dataset_id not loaded"):
            client._build_api_url()  # noqa: SLF001

    @patch("requests.post")
    def test_send_events_success(
        self,
        mock_post: MagicMock,
        meta_api_config: MetaApiConfig,
        sample_event_batch: MetaEventBatch,
    ) -> None:
        """Test successful event send."""
        # Setup client with credentials
        client = MetaConversionsAPIClient(meta_api_config)
        client.dataset_id = "123456789"
        client.access_token = "test_token"

        # Mock successful API response
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "events_received": 1,
            "messages": [],
            "fbtrace_id": "test_trace_id",
        }
        mock_post.return_value = mock_response

        # Send events
        result = client.send_events(sample_event_batch)

        # Verify API call
        mock_post.assert_called_once()
        call_args = mock_post.call_args
        assert call_args.args[0] == "https://graph.facebook.com/v21.0/123456789/events"
        assert "data" in call_args.kwargs["json"]
        assert "access_token" in call_args.kwargs["json"]
        assert call_args.kwargs["json"]["access_token"] == "test_token"
        assert call_args.kwargs["timeout"] == 30

        # Verify result
        assert result["events_received"] == 1
        assert result["fbtrace_id"] == "test_trace_id"

    @patch("requests.post")
    def test_send_events_with_test_code(
        self,
        mock_post: MagicMock,
        meta_api_config_with_test_code: MetaApiConfig,
        sample_event_batch: MetaEventBatch,
    ) -> None:
        """Test event send includes test_event_code when provided."""
        # Setup client with credentials
        client = MetaConversionsAPIClient(meta_api_config_with_test_code)
        client.dataset_id = "123456789"
        client.access_token = "test_token"

        # Mock successful API response
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"events_received": 1}
        mock_post.return_value = mock_response

        # Send events
        client.send_events(sample_event_batch)

        # Verify test_event_code is included in payload
        call_args = mock_post.call_args
        assert "test_event_code" in call_args.kwargs["json"]
        assert call_args.kwargs["json"]["test_event_code"] == "TEST12345"

    def test_send_events_batch_size_validation(
        self,
        meta_api_config: MetaApiConfig,
    ) -> None:
        """Test batch size validation (max 1000 events)."""
        client = MetaConversionsAPIClient(meta_api_config)
        client.dataset_id = "123456789"
        client.access_token = "test_token"

        # Create batch with 1001 events
        recent_timestamp = int(time.time()) - 3600  # 1 hour ago
        events = [
            MetaEvent(
                event_name="Purchase",
                event_time=recent_timestamp,
                user_data=UserData(em=["test@example.com"]),
                custom_data=CustomData(value=10.0, currency="USD"),
            )
            for _ in range(1001)
        ]
        large_batch = MetaEventBatch(data=events)

        # Should raise ValueError
        with pytest.raises(ValueError, match="Batch size 1001 exceeds limit 1000"):
            client.send_events(large_batch)

    @patch("requests.post")
    def test_send_events_api_error_4xx(
        self,
        mock_post: MagicMock,
        meta_api_config: MetaApiConfig,
        sample_event_batch: MetaEventBatch,
    ) -> None:
        """Test handles 4xx client errors."""
        # Setup client
        client = MetaConversionsAPIClient(meta_api_config)
        client.dataset_id = "123456789"
        client.access_token = "test_token"

        # Mock 400 Bad Request
        mock_response = MagicMock()
        mock_response.status_code = 400
        mock_response.raise_for_status.side_effect = requests.HTTPError(
            "400 Bad Request",
        )
        mock_post.return_value = mock_response

        # Should raise HTTPError
        with pytest.raises(requests.HTTPError):
            client.send_events(sample_event_batch)

    @patch("requests.post")
    def test_send_events_api_error_5xx(
        self,
        mock_post: MagicMock,
        meta_api_config: MetaApiConfig,
        sample_event_batch: MetaEventBatch,
    ) -> None:
        """Test handles 5xx server errors."""
        # Setup client
        client = MetaConversionsAPIClient(meta_api_config)
        client.dataset_id = "123456789"
        client.access_token = "test_token"

        # Mock 500 Internal Server Error
        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.raise_for_status.side_effect = requests.HTTPError(
            "500 Internal Server Error",
        )
        mock_post.return_value = mock_response

        # Should raise HTTPError
        with pytest.raises(requests.HTTPError):
            client.send_events(sample_event_batch)

    def test_send_events_without_access_token(
        self,
        meta_api_config: MetaApiConfig,
        sample_event_batch: MetaEventBatch,
    ) -> None:
        """Test send_events raises error without access_token loaded."""
        client = MetaConversionsAPIClient(meta_api_config)
        client.dataset_id = "123456789"
        # access_token not set

        with pytest.raises(ValueError, match="access_token not loaded"):
            client.send_events(sample_event_batch)

    @patch("requests.post")
    def test_send_events_serializes_events_correctly(
        self,
        mock_post: MagicMock,
        meta_api_config: MetaApiConfig,
    ) -> None:
        """Test events are properly serialized to dicts."""
        client = MetaConversionsAPIClient(meta_api_config)
        client.dataset_id = "123456789"
        client.access_token = "test_token"

        # Create event with optional fields
        recent_timestamp = int(time.time()) - 3600  # 1 hour ago
        event = MetaEvent(
            event_name="Purchase",
            event_time=recent_timestamp,
            event_id="order_12345",
            user_data=UserData(
                em=["hashed_email"],
                ph=["+1234567890"],
                external_id=["cust_123"],
            ),
            custom_data=CustomData(
                value=99.99,
                currency="USD",
                order_id="order_12345",
            ),
        )
        batch = MetaEventBatch(data=[event])

        # Mock success
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"events_received": 1}
        mock_post.return_value = mock_response

        client.send_events(batch)

        # Check serialized event structure
        call_args = mock_post.call_args
        payload = call_args.kwargs["json"]
        serialized_event = payload["data"][0]

        # Verify required fields
        assert serialized_event["event_name"] == "Purchase"
        assert serialized_event["event_time"] == recent_timestamp
        assert serialized_event["event_id"] == "order_12345"
        assert serialized_event["action_source"] == "physical_store"

        # Verify nested objects
        assert "user_data" in serialized_event
        assert "custom_data" in serialized_event
        assert serialized_event["user_data"]["em"] == ["hashed_email"]
        assert serialized_event["custom_data"]["value"] == 99.99

    @patch("api.time.sleep")
    @patch("requests.post")
    def test_send_events_retry_on_rate_limit(
        self,
        mock_post: MagicMock,
        mock_sleep: MagicMock,
        meta_api_config: MetaApiConfig,
        sample_event_batch: MetaEventBatch,
    ) -> None:
        """Test retries on 429 rate limit error."""
        client = MetaConversionsAPIClient(meta_api_config)
        client.dataset_id = "123456789"
        client.access_token = "test_token"

        # First attempt: 429 Too Many Requests
        mock_response_429 = MagicMock()
        mock_response_429.status_code = 429
        error_429 = requests.HTTPError()
        error_429.response = mock_response_429
        mock_response_429.raise_for_status.side_effect = error_429

        # Second attempt: Success
        mock_response_200 = MagicMock()
        mock_response_200.status_code = 200
        mock_response_200.json.return_value = {"events_received": 1}

        mock_post.side_effect = [mock_response_429, mock_response_200]

        result = client.send_events(sample_event_batch)

        assert result == {"events_received": 1}
        assert mock_post.call_count == 2
        mock_sleep.assert_called_once_with(1)  # 2^0 = 1 second

    @patch("api.time.sleep")
    @patch("requests.post")
    def test_send_events_max_retries_exceeded(
        self,
        mock_post: MagicMock,
        mock_sleep: MagicMock,
        meta_api_config: MetaApiConfig,
        sample_event_batch: MetaEventBatch,
    ) -> None:
        """Test fails after max_retries exceeded."""
        client = MetaConversionsAPIClient(meta_api_config)
        client.dataset_id = "123456789"
        client.access_token = "test_token"

        # All attempts fail with 503
        mock_response = MagicMock()
        mock_response.status_code = 503
        error_503 = requests.HTTPError()
        error_503.response = mock_response
        mock_response.raise_for_status.side_effect = error_503
        mock_post.return_value = mock_response

        with pytest.raises(requests.HTTPError):
            client.send_events(sample_event_batch)

        # Should try max_retries + 1 times (4 total with default max_retries=3)
        assert mock_post.call_count == 4
        assert mock_sleep.call_count == 3  # Sleep between attempts

    @patch("api.time.sleep")
    @patch("requests.post")
    def test_send_events_retry_on_request_exception(
        self,
        mock_post: MagicMock,
        mock_sleep: MagicMock,
        meta_api_config: MetaApiConfig,
        sample_event_batch: MetaEventBatch,
    ) -> None:
        """Test retries on network errors."""
        client = MetaConversionsAPIClient(meta_api_config)
        client.dataset_id = "123456789"
        client.access_token = "test_token"

        # First attempt: timeout
        # Second attempt: success
        mock_response_success = MagicMock()
        mock_response_success.status_code = 200
        mock_response_success.json.return_value = {"events_received": 1}

        mock_post.side_effect = [
            requests.Timeout("Connection timeout"),
            mock_response_success,
        ]

        result = client.send_events(sample_event_batch)

        assert result == {"events_received": 1}
        assert mock_post.call_count == 2
        mock_sleep.assert_called_once_with(1)

    @patch("requests.post")
    def test_send_events_network_error_raises(
        self,
        mock_post: MagicMock,
        meta_api_config: MetaApiConfig,
        sample_event_batch: MetaEventBatch,
    ) -> None:
        """Test network errors raise after max retries exhausted."""
        client = MetaConversionsAPIClient(meta_api_config)
        client.dataset_id = "123456789"
        client.access_token = "test_token"

        mock_post.side_effect = requests.Timeout("Connection timeout")

        with pytest.raises(requests.Timeout):
            client.send_events(sample_event_batch)

        # Should try max_retries + 1 times (4 total with default max_retries=3)
        assert mock_post.call_count == 4
