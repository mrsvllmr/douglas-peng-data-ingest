"""Unit tests for the teams_notifier public send_card API."""

from __future__ import annotations

from pathlib import Path

import pytest

from teams_notifier import ConfigError, send_card
from teams_notifier.client import TeamsWebhookClient

DATA_DIR = Path(__file__).parent.parent / "data"
WEBHOOK_URL = "https://example.webhook.office.com/webhookb2/test-channel"
MOCK_RESPONSE = {"status_code": 200, "success": True, "retries": 0}

_MINIMAL_CARD = {
    "$schema": "https://adaptivecards.io/schemas/adaptive-card.json",
    "type": "AdaptiveCard",
    "version": "1.5",
    "body": [{"type": "TextBlock", "text": "Hello Teams!"}],
}

_ALERT_VARIABLES = {
    "severity": "high",
    "status": "FAILED",
    "pipeline_name": "my_pipeline",
    "timestamp": "2026-03-11T00:00:00Z",
}


def _write_config(
    tmp_path: Path,
    template_name: str,
    template_file: Path,
    webhook_url: str = WEBHOOK_URL,
) -> Path:
    content = (
        "channels:\n"
        f"  alerts:\n"
        f'    webhook_url: "{webhook_url}"\n'
        "templates:\n"
        f"  {template_name}:\n"
        f'    path: "{template_file}"\n'
    )
    config_file = tmp_path / "config.yaml"
    config_file.write_text(content)
    return config_file


@pytest.mark.unit
def test_send_card_with_channel_and_template(mocker, tmp_path) -> None:
    """send_card resolves channel and template from config and calls send once."""
    mock_send = mocker.patch.object(
        TeamsWebhookClient,
        "send",
        return_value=MOCK_RESPONSE,
    )
    config_path = _write_config(
        tmp_path,
        "alert_high",
        DATA_DIR / "alert_template.json",
    )

    result = send_card(
        config_path=config_path,
        channel="alerts",
        template="alert_high",
        variables=_ALERT_VARIABLES,
    )

    mock_send.assert_called_once()
    assert result == MOCK_RESPONSE


@pytest.mark.unit
def test_send_card_with_inline_card_dict(mocker) -> None:
    """send_card with a card dict posts directly without template rendering."""
    mock_send = mocker.patch.object(
        TeamsWebhookClient,
        "send",
        return_value=MOCK_RESPONSE,
    )

    result = send_card(webhook_url=WEBHOOK_URL, card=_MINIMAL_CARD)

    mock_send.assert_called_once()
    assert result == MOCK_RESPONSE


@pytest.mark.unit
def test_send_card_unknown_channel_raises(tmp_path) -> None:
    """ConfigError raised when channel name is not in config."""
    config_path = _write_config(
        tmp_path,
        "alert_high",
        DATA_DIR / "alert_template.json",
    )

    with pytest.raises(ConfigError, match="Unknown channel"):
        send_card(
            config_path=config_path,
            channel="nonexistent_channel",
            card=_MINIMAL_CARD,
        )


@pytest.mark.unit
def test_send_card_unknown_template_raises(tmp_path) -> None:
    """ConfigError raised when template name is not in config."""
    config_path = _write_config(
        tmp_path,
        "alert_high",
        DATA_DIR / "alert_template.json",
    )

    with pytest.raises(ConfigError, match="Unknown template"):
        send_card(
            config_path=config_path,
            channel="alerts",
            template="nonexistent_template",
        )


@pytest.mark.unit
def test_send_card_direct_webhook_url(mocker) -> None:
    """send_card accepts a direct webhook_url without any config."""
    mock_send = mocker.patch.object(
        TeamsWebhookClient,
        "send",
        return_value=MOCK_RESPONSE,
    )

    result = send_card(webhook_url=WEBHOOK_URL, card=_MINIMAL_CARD)

    mock_send.assert_called_once()
    assert result["success"] is True


@pytest.mark.unit
def test_send_card_direct_template_path(mocker, tmp_path) -> None:
    """send_card renders a template from a direct file path with no config needed."""
    mock_send = mocker.patch.object(
        TeamsWebhookClient,
        "send",
        return_value=MOCK_RESPONSE,
    )
    template_file = tmp_path / "simple.json"
    template_file.write_text(
        '{"$schema": "...", "type": "AdaptiveCard", "version": "1.5",'
        ' "body": [{"type": "TextBlock", "text": "{{ message }}"}]}',
    )

    result = send_card(
        webhook_url=WEBHOOK_URL,
        template_path=template_file,
        variables={"message": "Hello from template"},
    )

    mock_send.assert_called_once()
    assert result == MOCK_RESPONSE


@pytest.mark.unit
def test_send_card_with_variables(mocker, tmp_path) -> None:
    """Template variables are substituted correctly in the rendered card."""
    template_file = tmp_path / "greeting.json"
    template_file.write_text(
        '{"type": "AdaptiveCard", "version": "1.5",'
        ' "body": [{"type": "TextBlock", "text": "Hello {{ name }}!"}]}',
    )

    captured: dict = {}

    def capture_send(url, payload):  # noqa: ANN202
        captured.update(payload)
        return MOCK_RESPONSE

    mocker.patch.object(TeamsWebhookClient, "send", side_effect=capture_send)

    send_card(
        webhook_url=WEBHOOK_URL,
        template_path=template_file,
        variables={"name": "World"},
    )

    card_body = captured["attachments"][0]["content"]["body"]
    assert card_body[0]["text"] == "Hello World!"


@pytest.mark.unit
def test_send_card_connector_pattern(mocker, tmp_path) -> None:
    """Prefect connector pattern: direct webhook_url, template_path, and variables."""
    mock_send = mocker.patch.object(
        TeamsWebhookClient,
        "send",
        return_value=MOCK_RESPONSE,
    )
    template_file = tmp_path / "connector_error.json"
    template_file.write_text(
        '{"type": "AdaptiveCard", "version": "1.5", "body": ['
        '{"type": "TextBlock", "text": "{{ connector_name }}: {{ error }}"}]}',
    )

    result = send_card(
        webhook_url=WEBHOOK_URL,
        template_path=template_file,
        variables={"connector_name": "test", "error": "oops"},
    )

    mock_send.assert_called_once()
    assert result == MOCK_RESPONSE


@pytest.mark.unit
def test_send_card_no_channel_or_url_raises() -> None:
    """ConfigError raised when neither channel nor webhook_url is provided."""
    with pytest.raises(ConfigError, match="Either 'channel' or 'webhook_url'"):
        send_card(card=_MINIMAL_CARD)


@pytest.mark.unit
def test_send_card_no_template_or_card_raises() -> None:
    """ConfigError raised when neither template, template_path, nor card is provided."""
    with pytest.raises(
        ConfigError,
        match="One of 'template', 'template_path', or 'card'",
    ):
        send_card(webhook_url=WEBHOOK_URL)
