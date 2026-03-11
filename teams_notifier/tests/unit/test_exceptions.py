"""Unit tests for the teams_notifier exception hierarchy."""

from __future__ import annotations

import pytest

from teams_notifier.exceptions import (
    ConfigError,
    TeamsNotifierError,
    TemplateError,
    WebhookError,
    WebhookHTTPError,
)


@pytest.mark.unit
def test_teams_notifier_error_is_base_exception() -> None:
    assert issubclass(TeamsNotifierError, Exception)


@pytest.mark.unit
def test_config_error_inherits_from_base() -> None:
    assert issubclass(ConfigError, TeamsNotifierError)


@pytest.mark.unit
def test_template_error_inherits_from_base() -> None:
    assert issubclass(TemplateError, TeamsNotifierError)


@pytest.mark.unit
def test_webhook_error_inherits_from_base() -> None:
    assert issubclass(WebhookError, TeamsNotifierError)


@pytest.mark.unit
def test_webhook_http_error_inherits_from_webhook_error() -> None:
    assert issubclass(WebhookHTTPError, WebhookError)


@pytest.mark.unit
def test_webhook_http_error_stores_status_code() -> None:
    err = WebhookHTTPError(status_code=404, message="Not Found")

    assert err.status_code == 404


@pytest.mark.unit
def test_webhook_http_error_has_message() -> None:
    err = WebhookHTTPError(status_code=500, message="Internal Server Error")

    assert str(err) == "Internal Server Error"
