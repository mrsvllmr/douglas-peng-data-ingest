"""Unit tests for the TeamsWebhookClient HTTP client."""

from __future__ import annotations

import logging

import pytest
import requests

from teams_notifier.client import TeamsWebhookClient
from teams_notifier.exceptions import WebhookError, WebhookHTTPError

WEBHOOK_URL = (
    "https://example.webhook.office.com/webhookb2/abc123/IncomingWebhook/abc/def"
)


class MockResponse:
    """Minimal mock for requests.Response."""

    def __init__(self, status_code: int, text: str = "1") -> None:
        """Initialise with status code and response text.

        Args:
            status_code: The HTTP status code.
            text: The response body text.

        """
        self.status_code = status_code
        self.text = text


@pytest.fixture
def client() -> TeamsWebhookClient:
    """Return a TeamsWebhookClient with fast backoff for tests.

    Returns:
        A TeamsWebhookClient configured for testing.

    """
    return TeamsWebhookClient(timeout=5, max_retries=2, backoff_factor=2.0)


@pytest.mark.unit
def test_send_success(mocker, client) -> None:
    """A 200 response with body '1' is returned without raising."""
    mocker.patch.object(requests.Session, "post", return_value=MockResponse(200, "1"))

    result = client.send(WEBHOOK_URL, {"type": "message"})

    assert result["success"] is True


@pytest.mark.unit
def test_send_returns_response_info(mocker, client) -> None:
    """Return dict contains status_code, success, and retries keys."""
    mocker.patch.object(requests.Session, "post", return_value=MockResponse(200, "1"))

    result = client.send(WEBHOOK_URL, {"type": "message"})

    assert "status_code" in result
    assert "success" in result
    assert "retries" in result
    assert result["status_code"] == 200
    assert result["retries"] == 0


@pytest.mark.unit
def test_send_http_error_raises_webhook_http_error(mocker, client) -> None:
    """A 400 response raises WebhookHTTPError immediately without retry."""
    mocker.patch.object(requests.Session, "post", return_value=MockResponse(400))
    mocker.patch("teams_notifier.client.time.sleep")

    with pytest.raises(WebhookHTTPError) as exc_info:
        client.send(WEBHOOK_URL, {"type": "message"})

    assert exc_info.value.status_code == 400


@pytest.mark.unit
def test_send_retries_on_429(mocker, client) -> None:
    """A 429 response is retried; second call returns 200 without raising."""
    mock_post = mocker.patch.object(
        requests.Session,
        "post",
        side_effect=[MockResponse(429), MockResponse(200, "1")],
    )
    mocker.patch("teams_notifier.client.time.sleep")

    result = client.send(WEBHOOK_URL, {"type": "message"})

    assert mock_post.call_count == 2
    assert result["success"] is True


@pytest.mark.unit
def test_send_retries_on_500(mocker, client) -> None:
    """A 500 response is retried; second call returns 200 without raising."""
    mock_post = mocker.patch.object(
        requests.Session,
        "post",
        side_effect=[MockResponse(500), MockResponse(200, "1")],
    )
    mocker.patch("teams_notifier.client.time.sleep")

    result = client.send(WEBHOOK_URL, {"type": "message"})

    assert mock_post.call_count == 2
    assert result["success"] is True


@pytest.mark.unit
def test_send_retries_on_429_in_body(mocker, client) -> None:
    """A 200 with Teams 429 marker in body is retried; clean 200 succeeds."""
    teams_429_body = "Microsoft Teams endpoint returned HTTP error 429"
    mock_post = mocker.patch.object(
        requests.Session,
        "post",
        side_effect=[MockResponse(200, teams_429_body), MockResponse(200, "1")],
    )
    mocker.patch("teams_notifier.client.time.sleep")

    result = client.send(WEBHOOK_URL, {"type": "message"})

    assert mock_post.call_count == 2
    assert result["success"] is True


@pytest.mark.unit
def test_send_exhausts_retries_raises(mocker, client) -> None:
    """When all attempts return 429, WebhookHTTPError is raised."""
    # client has max_retries=2, so total 3 attempts
    mocker.patch.object(
        requests.Session,
        "post",
        side_effect=[MockResponse(429), MockResponse(429), MockResponse(429)],
    )
    mocker.patch("teams_notifier.client.time.sleep")

    with pytest.raises(WebhookHTTPError) as exc_info:
        client.send(WEBHOOK_URL, {"type": "message"})

    assert exc_info.value.status_code == 429


@pytest.mark.unit
def test_send_timeout_raises_webhook_error(mocker, client) -> None:
    """requests.Timeout is wrapped and re-raised as WebhookError."""
    mocker.patch.object(requests.Session, "post", side_effect=requests.Timeout)

    with pytest.raises(WebhookError):
        client.send(WEBHOOK_URL, {"type": "message"})


@pytest.mark.unit
def test_send_connection_error_raises_webhook_error(mocker, client) -> None:
    """requests.ConnectionError is wrapped and re-raised as WebhookError."""
    mocker.patch.object(requests.Session, "post", side_effect=requests.ConnectionError)

    with pytest.raises(WebhookError):
        client.send(WEBHOOK_URL, {"type": "message"})


@pytest.mark.unit
def test_send_does_not_log_full_webhook_url(mocker, client, caplog) -> None:
    """The full webhook URL must never appear in log output."""
    mocker.patch.object(requests.Session, "post", return_value=MockResponse(200, "1"))

    with caplog.at_level(logging.DEBUG, logger="teams_notifier.client"):
        client.send(WEBHOOK_URL, {"type": "message"})

    assert WEBHOOK_URL not in caplog.text


@pytest.mark.unit
def test_send_logs_masked_url(mocker, client, caplog) -> None:
    """A masked URL (scheme+host only) appears in the log output."""
    mocker.patch.object(requests.Session, "post", return_value=MockResponse(200, "1"))

    with caplog.at_level(logging.DEBUG, logger="teams_notifier.client"):
        client.send(WEBHOOK_URL, {"type": "message"})

    assert "example.webhook.office.com" in caplog.text
    assert "***" in caplog.text
